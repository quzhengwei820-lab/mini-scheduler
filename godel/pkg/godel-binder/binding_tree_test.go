package binder

import (
	"slices"
	"testing"

	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func subtreePod(name, minimum, path string) *v1.Pod {
	p := assumed(name, minimum)
	p.Annotations[queue.GangPathAnnotation] = path
	return p
}

func TestBinderTreeUsesOnlyAssumedAndActiveBoundMembers(t *testing.T) {
	r := &recorder{}
	b := New(r, "mini", "nvidia.com/gpu")
	n := target("6")
	// Root and worker-set both require one child. Each worker needs two
	// distinct roles. Two Pods in the same role cannot satisfy both.
	a := subtreePod("a", "1", "workers:1/w1:2/train:2")
	a.Spec.NodeName = n.Name
	x := subtreePod("x", "1", "workers:1/w1:2/train:2")
	y := subtreePod("y", "1", "workers:1/w1:2/eval:1")
	y.Annotations["mini-scheduler.io/pod-state"] = "dispatched"
	if !run(t, b, 0, n, a, x, y) || len(r.binds) != 0 || len(r.rejects) != 0 {
		t.Fatalf("unassumed role counted: %+v", r)
	}
	y.Annotations["mini-scheduler.io/pod-state"] = "assumed"
	if run(t, b, 1, n, a, x, y) || !slices.Equal(r.binds, []string{"y=n", "x=n"}) {
		t.Fatalf("valid subtree rejected: %+v", r)
	}
	// No informer confirmation for x and y yet. They count exactly once.
	z := subtreePod("z", "1", "workers:1/w1:2/train:2")
	if run(t, b, 2, n, a, x, y, z) || !slices.Equal(r.binds, []string{"y=n", "x=n", "z=n"}) {
		t.Fatalf("incorrect confirmed member accounting: %+v", r)
	}
}

func TestBinderTreeWaitsForPartialOptionalChild(t *testing.T) {
	r := &recorder{}
	b := New(r, "mini", "nvidia.com/gpu")
	a := subtreePod("a", "1", "m1:1/leaf:1")
	z := subtreePod("z", "1", "m2:1/leaf:2")
	for _, sec := range []int64{0, 4} {
		if !run(t, b, sec, target("3"), a, z) || len(r.binds) != 0 || len(r.rejects) != 0 {
			t.Fatalf("partial handoff at %d: %+v", sec, r)
		}
	}
	if !run(t, b, 5, target("3"), a, z) || len(r.binds) != 0 || len(r.rejects) != 2 {
		t.Fatalf("incomplete subtree did not expire: %+v", r)
	}
}

func TestBinderTreeInvalidPathsRejected(t *testing.T) {
	for _, path := range []string{"m:2/l:1", "m:1", "broken", ""} {
		r := &recorder{}
		b := New(r, "mini", "nvidia.com/gpu")
		a := subtreePod("a", "1", "m:1/l:1")
		z := subtreePod("z", "1", path)
		if path == "" {
			delete(z.Annotations, queue.GangPathAnnotation)
		}
		if !run(t, b, 0, target("2"), a, z) || len(r.rejects) != 2 || len(r.binds) != 0 {
			t.Fatalf("accepted inconsistent path %q: %+v", path, r)
		}
	}
}

func TestBinderTreeRollsBackFailedSubtree(t *testing.T) {
	n := target("3")
	n.Status.Allocatable[v1.ResourceCPU] = resource.MustParse("1")
	n.Status.Allocatable[podutil.ResourceMilliGPU] = resource.MustParse("1000")
	n.Status.Allocatable[podutil.ResourceGPUMemory] = resource.MustParse("80")
	n.Annotations = map[string]string{podutil.EGPUCardsAnnotation: `{"card":{"milliGPU":1000,"gpuMemory":80}}`}
	for _, minimum := range []string{"1", "2"} {
		r := &recorder{}
		b := New(r, "mini", "nvidia.com/gpu")
		task := func(name, path, cpu, milli string) *v1.Pod {
			p := subtreePod(name, minimum, path)
			p.Annotations[podutil.EGPUCardAnnotation] = "card"
			p.Spec.Containers = []v1.Container{{Name: "job", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
				v1.ResourceCPU:            resource.MustParse(cpu),
				podutil.ResourceMilliGPU:  resource.MustParse(milli),
				podutil.ResourceGPUMemory: resource.MustParse("40"),
			}}}}
			return p
		}
		// a fits, but b no longer fits on the same card. Child x fails,
		// freeing both its CPU and card reservation for sibling y.
		a := task("a", "x:2/l1:1", "600m", "600")
		x := task("b", "x:2/l2:1", "100m", "500")
		z := task("z", "y:1/l1:1", "600m", "600")
		if !run(t, b, 0, n, z, a, x) {
			t.Fatal("rejected tasks need another pass")
		}
		if minimum == "1" {
			if !slices.Equal(r.binds, []string{"z=n"}) || !slices.Equal(r.rejects, []string{"a", "b"}) {
				t.Fatalf("failed child leaked reservations: %+v", r)
			}
		} else if len(r.binds) != 0 || len(r.rejects) != 3 {
			t.Fatalf("bound a partial root: %+v", r)
		}
	}
}
