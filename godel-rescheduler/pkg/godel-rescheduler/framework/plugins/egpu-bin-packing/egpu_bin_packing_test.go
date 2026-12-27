package egpubinpacking

import (
	"testing"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Run the real scheduler filters with only opt-in policy checks stubbed out.
type handle struct{ *runtime.PodScheduler }

func (handle) CheckMovementItem(p *v1.Pod) bool { return p.Labels["move"] == "yes" }

func node(name string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"nodeLevel": "gpu", "accelerator": "a100"},
			Annotations: map[string]string{podutil.EGPUCardsAnnotation: `{"0":{"milliGPU":1000,"gpuMemory":100},"1":{"milliGPU":1000,"gpuMemory":100}}`}},
		Status: v1.NodeStatus{
			Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
			Allocatable: v1.ResourceList{podutil.ResourceMilliGPU: resource.MustParse("2000"), podutil.ResourceGPUMemory: resource.MustParse("200"), v1.ResourcePods: resource.MustParse("10")},
		},
	}
}

func pod(name, host, card, milli, memory string, movable bool) *v1.Pod {
	p := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "test", UID: types.UID(name),
			Annotations: map[string]string{podutil.EGPUCardAnnotation: card}},
		Spec: v1.PodSpec{NodeName: host, Containers: []v1.Container{{Name: "worker", Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{podutil.ResourceMilliGPU: resource.MustParse(milli), podutil.ResourceGPUMemory: resource.MustParse(memory)},
		}}}},
	}
	if movable {
		p.Labels = map[string]string{"move": "yes"}
	}
	return p
}

func snapshot(objects ...any) *cache.ReschedulingSnapshot {
	c := cache.New("nvidia.com/gpu")
	for _, o := range objects {
		c.Upsert(o)
	}
	return c.UpdateSnapshot()
}

func plan(t *testing.T, s *cache.ReschedulingSnapshot, limit int) []api.PodMovement {
	t.Helper()
	plugin := &EGPUBinPacking{Handle: handle{runtime.NewPodScheduler()}, MaxMovements: limit}
	detected, err := plugin.Detect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	moves, err := plugin.Reschedule(t.Context(), s, detected)
	if err != nil {
		t.Fatal(err)
	}
	return moves
}

func TestFullCardDrain(t *testing.T) {
	a, b := node("a"), node("b")
	first := pod("small", "a", "0", "100", "10", true)
	second := pod("large", "a", "0", "100", "20", true)
	tight := pod("tight", "b", "1", "800", "70", false)
	loose := pod("loose", "b", "0", "500", "40", false)
	s := snapshot(a, b, first, second, tight, loose)
	if m := plan(t, s, 1); len(m) != 0 {
		t.Fatalf("budget split drain: %+v", m)
	}
	moves := plan(t, s, 2)
	if len(moves) != 2 || moves[0].Pod.Name != "large" || moves[1].Pod.Name != "small" {
		t.Fatalf("wrong order: %+v", moves)
	}
	for _, m := range moves {
		if m.PreviousNode != "a" || m.PreviousCard != "0" || m.TargetNode != "b" || m.TargetCard != "1" {
			t.Fatalf("not best fit: %+v", m)
		}
	}
	if (*s.Infos["a"].Node.Cards)[0].Used.MilliGPU != 200 || first.Spec.NodeName != "a" || second.Annotations[podutil.EGPUCardAnnotation] != "0" {
		t.Fatal("trial modified original snapshot")
	}
}

func TestSameNode(t *testing.T) {
	n := node("a")
	n.Status.Allocatable[v1.ResourcePods] = resource.MustParse("2")
	s := snapshot(n, pod("source", "a", "0", "100", "20", true), pod("target", "a", "1", "500", "60", true))
	m := plan(t, s, 2)
	if len(m) != 1 || m[0].PreviousNode != m[0].TargetNode || m[0].PreviousCard != "0" || m[0].TargetCard != "1" {
		t.Fatalf("wrong card movement: %+v", m)
	}
}

func TestNoUnsafeOrFruitlessDrain(t *testing.T) {
	for name, modify := range map[string]func(*v1.Node, *v1.Pod, *v1.Pod){
		"node level":           func(n *v1.Node, _, _ *v1.Pod) { n.Labels["nodeLevel"] = "other" },
		"accelerator":          func(n *v1.Node, _, _ *v1.Pod) { n.Labels["accelerator"] = "h100" },
		"selector":             func(_ *v1.Node, p, _ *v1.Pod) { p.Spec.NodeSelector = map[string]string{"rack": "none"} },
		"empty target":         func(_ *v1.Node, _, p *v1.Pod) { p.Spec.Containers = nil },
		"protected allocation": func(_ *v1.Node, p, _ *v1.Pod) { p.Labels = nil },
		"unknown card":         func(_ *v1.Node, _, p *v1.Pod) { p.Annotations = nil },
		"partial fits only": func(_ *v1.Node, _, p *v1.Pod) {
			p.Spec.Containers[0].Resources.Requests[podutil.ResourceMilliGPU] = resource.MustParse("850")
		},
		"missing pod slot": func(n *v1.Node, _, _ *v1.Pod) { n.Status.Allocatable[v1.ResourcePods] = resource.MustParse("2") },
	} {
		t.Run(name, func(t *testing.T) {
			b := node("b")
			first := pod("first", "a", "0", "100", "10", true)
			second := pod("second", "a", "0", "100", "10", true)
			dst := pod("target", "b", "0", "800", "80", false)
			modify(b, second, dst)
			s := snapshot(node("a"), b, first, second, dst)
			if m := plan(t, s, 3); len(m) > 0 {
				t.Fatalf("unexpected movement: %+v", m)
			}
			if (*s.Infos["a"].Node.Cards)[0].Used.MilliGPU != 200 {
				t.Fatal("partial drain leaked")
			}
		})
	}
}

func TestMismatchedComputeAndMemoryCannotCombine(t *testing.T) {
	s := snapshot(node("a"), node("b"), pod("source", "a", "0", "200", "20", true),
		pod("compute-heavy", "b", "0", "900", "60", false), pod("memory-heavy", "b", "1", "600", "90", false))
	if m := plan(t, s, 1); len(m) > 0 {
		t.Fatalf("cross-card fit: %+v", m)
	}
}

func TestDrainMultipleSourcesIntoOneReceiver(t *testing.T) {
	s := snapshot(node("a"), node("b"), pod("first", "a", "0", "100", "10", true),
		pod("second", "a", "1", "100", "10", true), pod("receiver", "b", "1", "600", "60", true))
	m := plan(t, s, 3)
	if len(m) != 2 || m[0].PreviousCard != "0" || m[1].PreviousCard != "1" || m[0].TargetNode != "b" || m[1].TargetNode != "b" {
		t.Fatalf("inconsistent card roles: %+v", m)
	}
}
