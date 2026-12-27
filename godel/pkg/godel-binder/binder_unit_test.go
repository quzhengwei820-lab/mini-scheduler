package binder

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type recorder struct {
	communicator.Communicator
	binds, rejects []string
	failure        map[string]error
}

func (r *recorder) BindPod(_ context.Context, p *v1.Pod, node string) error {
	r.binds = append(r.binds, p.Name+"="+node)
	return r.failure[p.Name]
}

func (r *recorder) RejectPod(_ context.Context, p *v1.Pod) error {
	r.rejects = append(r.rejects, p.Name)
	return nil
}

func assumed(name, minimum string) *v1.Pod {
	p := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: name, UID: types.UID(name), ResourceVersion: "1", Annotations: map[string]string{
			"mini-scheduler.io/pod-state": "assumed", "mini-scheduler.io/selected-scheduler": "mini",
			"mini-scheduler.io/assumed-node": "n", "mini-scheduler.io/assumed-node-uid": "n1",
		}},
		Spec: v1.PodSpec{SchedulerName: "mini"},
	}
	if minimum != "" {
		p.Annotations[queue.GangAnnotation] = "train"
		p.Annotations[queue.MinMemberAnnotation] = minimum
	}
	return p
}

func target(slots string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n", UID: "n1"},
		Status: v1.NodeStatus{
			Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
			Allocatable: v1.ResourceList{v1.ResourcePods: resource.MustParse(slots)},
		},
	}
}

func run(t *testing.T, b *Binder, second int64, n *v1.Node, pods ...*v1.Pod) bool {
	t.Helper()
	retry, err := b.CheckAndBindUnits(t.Context(), pods, []*v1.Node{n}, time.Unix(second, 0))
	if err != nil {
		t.Fatal(err)
	}
	return retry
}

func TestCheckGangBeforeBinding(t *testing.T) {
	for name, change := range map[string]func(*v1.Pod, *v1.Node){
		"node recreated": func(_ *v1.Pod, n *v1.Node) { n.UID = "n2" },
		"cordoned":       func(_ *v1.Pod, n *v1.Node) { n.Spec.Unschedulable = true },
		"node selector":  func(p *v1.Pod, _ *v1.Node) { p.Spec.NodeSelector = map[string]string{"pool": "gpu"} },
		"taint": func(_ *v1.Pod, n *v1.Node) {
			n.Spec.Taints = []v1.Taint{{Key: "dedicated", Effect: v1.TaintEffectNoSchedule}}
		},
		"gate":               func(p *v1.Pod, _ *v1.Node) { p.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: "sample.io/gate"}} },
		"minimum disagrees":  func(p *v1.Pod, _ *v1.Node) { p.Annotations[queue.MinMemberAnnotation] = "1" },
		"aggregate overflow": func(_ *v1.Pod, n *v1.Node) { n.Status.Allocatable[v1.ResourcePods] = resource.MustParse("2") },
	} {
		t.Run(name, func(t *testing.T) {
			r := &recorder{}
			b := New(r, "mini", "nvidia.com/gpu")
			a, z, n := assumed("a", "2"), assumed("z", "2"), target("3")
			other := assumed("foreign", "")
			other.Spec.SchedulerName = "default-scheduler"
			other.Spec.NodeName = "n"
			change(z, n)
			if !run(t, b, 0, n, z, other, a) || len(r.binds) != 0 || len(r.rejects) != 2 {
				t.Fatalf("binds=%v rejects=%v", r.binds, r.rejects)
			}
		})
	}
}

func TestPartialGangWaitsAndExpires(t *testing.T) {
	r := &recorder{}
	b := New(r, "mini", "nvidia.com/gpu")
	a, n := assumed("a", "2"), target("2")
	for _, second := range []int64{0, 4} {
		if !run(t, b, second, n, a) || len(r.rejects) != 0 || len(r.binds) != 0 {
			t.Fatal("incomplete gang should wait")
		}
	}
	if !run(t, b, 5, n, a) || !slices.Equal(r.rejects, []string{"a"}) || len(r.binds) != 0 {
		t.Fatal("partial assumption not rejected")
	}
	bound := assumed("b", "2")
	bound.Spec.NodeName = "n"
	if run(t, b, 6, n, a, bound) || !slices.Equal(r.binds, []string{"a=n"}) {
		t.Fatalf("bound member not counted: %v", r.binds)
	}
}

func TestSuccessfulPrefixSurvivesRejection(t *testing.T) {
	r := &recorder{failure: map[string]error{"b": apierrors.NewBadRequest("rejected")}}
	b := New(r, "mini", "nvidia.com/gpu")
	a, x, z, other := assumed("a", "3"), assumed("b", "3"), assumed("z", "3"), assumed("other", "")
	if !run(t, b, 0, target("3"), z, x, a, other) || !slices.Equal(r.binds, []string{"a=n", "b=n", "other=n"}) || !slices.Equal(r.rejects, []string{"b", "z"}) {
		t.Fatalf("binds=%v rejects=%v", r.binds, r.rejects)
	}
	delete(r.failure, "b")
	if run(t, b, 1, target("4"), x, a, other, z) || !slices.Equal(r.binds, []string{"a=n", "b=n", "other=n", "b=n", "z=n"}) {
		t.Fatalf("stale view replayed a successful binding: %v", r.binds)
	}
}

func TestAmbiguousRetainsResourcesAndBacksOff(t *testing.T) {
	r := &recorder{failure: map[string]error{"a": errors.New("connection closed")}}
	b := New(r, "mini", "nvidia.com/gpu")
	a, other, n := assumed("a", ""), assumed("b", ""), target("1")
	var want []string
	for _, second := range []int64{0, 1, 3, 7, 15, 25} {
		want = append(want, "a=n")
		for range 2 {
			if !run(t, b, second, n, other, a) || !slices.Equal(r.binds, want) {
				t.Fatalf("retry at %d: %v", second, r.binds)
			}
		}
	}
	delete(r.failure, "a")
	if run(t, b, 35, n, a) || len(r.binds) != len(want)+1 {
		t.Fatalf("reservation counted twice: %v", r.binds)
	}
	if !run(t, b, 36, n, a, other) || len(r.binds) != len(want)+1 {
		t.Fatal("lost successful reservation before informer confirmation")
	}
	a.Spec.NodeName, a.ResourceVersion = "n", "2"
	if run(t, b, 37, n, a) || len(b.attempts) != 0 {
		t.Fatal("retained confirmed write after observation")
	}
}

type denyPreBind struct{}

func (denyPreBind) Name() string { return "deny" }
func (denyPreBind) PreBind(context.Context, *v1.Pod, string) error {
	return errors.New("policy rejected the pod")
}

func TestPreBindErrorHasNoPendingWrite(t *testing.T) {
	r := &recorder{}
	b := New(r, "mini", "nvidia.com/gpu", denyPreBind{})
	if !run(t, b, 0, target("1"), assumed("a", "")) || len(r.binds) != 0 || !slices.Equal(r.rejects, []string{"a"}) || len(b.attempts) != 0 {
		t.Fatalf("binds=%v rejects=%v attempts=%v", r.binds, r.rejects, b.attempts)
	}
}
