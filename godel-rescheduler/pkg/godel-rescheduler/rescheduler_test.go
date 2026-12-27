package rescheduler_test

import (
	"context"
	"testing"
	"time"

	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func start(t *testing.T, c config.GodelReschedulerConfiguration, client *fake.Clientset) func() (*api.PodMovement, error) {
	t.Helper()
	f := informers.NewSharedInformerFactory(client, 0)
	rs, err := rescheduler.New(client, f, c)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(f.Shutdown)
	t.Cleanup(cancel)
	f.Start(ctx.Done())
	return func() (*api.PodMovement, error) { return rs.RunOnce(ctx) }
}

func TestDryRunRefitsWithoutWriting(t *testing.T) {
	c := config.Default()
	client := fake.NewSimpleClientset(demo.Objects(c)...)
	run := start(t, c, client)
	for range 2 {
		m, err := run()
		if err != nil || m == nil || m.Pod.Name != "worker" || m.PreviousNode != "node-a" || m.TargetNode != "node-b" {
			t.Fatalf("movement=%+v, err=%v", m, err)
		}
		if m.SourceAfter.MilliCPU != 3000 || m.TargetAfter.MilliCPU != 1000 {
			t.Fatalf("incorrect projection: %+v", m)
		}
		// The caller must not be able to invalidate the cache via the proposal.
		delete(m.Pod.Labels, rescheduler.RescheduleLabel)
	}
	for _, a := range client.Actions() {
		if a.GetVerb() != "list" && a.GetVerb() != "watch" {
			t.Errorf("unexpected %s %s", a.GetVerb(), a.GetResource())
		}
	}
}

func TestNoMovement(t *testing.T) {
	for name, mutate := range map[string]func(*v1.Pod, *v1.Node){
		"not opted in": func(p *v1.Pod, _ *v1.Node) { p.Labels = nil },
		"unmanaged":    func(p *v1.Pod, _ *v1.Node) { p.OwnerReferences = nil },
		"gang":         func(p *v1.Pod, _ *v1.Node) { p.Annotations = map[string]string{"mini-scheduler.io/gang": "a"} },
		"gang path": func(p *v1.Pod, _ *v1.Node) {
			p.Annotations = map[string]string{"mini-scheduler.io/gang-path": "m0:1/l0:2"}
		},
		"selector": func(p *v1.Pod, _ *v1.Node) { p.Spec.NodeSelector = map[string]string{"zone": "a"} },
		"insufficient memory": func(p *v1.Pod, _ *v1.Node) {
			p.Spec.Containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("9Gi")
		},
		"no CPU improvement": func(_ *v1.Pod, n *v1.Node) { n.Status.Allocatable[v1.ResourceCPU] = resource.MustParse("1") },
		"cordoned":           func(_ *v1.Pod, n *v1.Node) { n.Spec.Unschedulable = true },
		"taint": func(_ *v1.Pod, n *v1.Node) {
			n.Spec.Taints = []v1.Taint{{Key: "dedicated", Effect: v1.TaintEffectNoSchedule}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := config.Default()
			objects := demo.Objects(c)
			mutate(objects[3].(*v1.Pod), objects[1].(*v1.Node))
			move, err := start(t, c, fake.NewSimpleClientset(objects...))()
			if err != nil || move != nil {
				t.Fatalf("movement=%+v, err=%v", move, err)
			}
		})
	}
}

func TestEviction(t *testing.T) {
	for _, tt := range []struct {
		name     string
		replicas int32
		denied   bool
	}{{"accepted", 2, false}, {"PDB denied", 2, true}, {"single replica", 1, false}} {
		t.Run(tt.name, func(t *testing.T) {
			c := config.Default()
			c.DryRun, c.Once, c.Namespace = false, true, "work"
			objects := demo.Objects(c)
			owner := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "workers", Namespace: "work", UID: "rs"}, Status: appsv1.ReplicaSetStatus{AvailableReplicas: tt.replicas}}
			client := fake.NewSimpleClientset(append(objects, owner)...)
			evictions := 0
			client.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "eviction" {
					t.Fatalf("unexpected create %v", a)
				}
				evictions++
				e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
				if e.Namespace != "work" || e.Name != "worker" || *e.DeleteOptions.Preconditions.UID != "worker" || *e.DeleteOptions.Preconditions.ResourceVersion != "1" {
					t.Fatalf("missing identity guard: %+v", e)
				}
				if tt.denied {
					return true, nil, apierrors.NewTooManyRequests("disruption budget", 0)
				}
				return true, nil, nil
			})
			m, err := start(t, c, client)()
			switch {
			case tt.replicas < 2:
				if err == nil || evictions != 0 {
					t.Fatalf("unguarded eviction, err=%v", err)
				}
			case tt.denied:
				if !apierrors.IsTooManyRequests(err) || evictions != 1 || m != nil {
					t.Fatalf("ignored denial, err=%v", err)
				}
			default:
				if err != nil || evictions != 1 || m == nil {
					t.Fatalf("evictions=%d, err=%v", evictions, err)
				}
			}
			for _, a := range client.Actions() {
				if a.GetVerb() == "delete" {
					t.Error("eviction must not fall back to delete")
				}
			}
		})
	}
}
