package binder

import (
	"fmt"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestBoundUsageIncrementalSnapshot(t *testing.T) {
	b := New(&recorder{}, "mini", "nvidia.com/gpu")
	n := target("4")
	p := assumed("p", "1")
	p.Spec.NodeName = n.Name
	p.Spec.Containers = []v1.Container{{Name: "train", Resources: v1.ResourceRequirements{
		Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("300m")},
	}}}
	foreign := assumed("other", "")
	foreign.Spec.NodeName, foreign.Spec.SchedulerName = n.Name, "default-scheduler"
	pods := []*v1.Pod{p, foreign}
	snapshot := func(wantCPU, wantSlots int64) {
		t.Helper()
		cycle, units := b.snapshot(pods, []*v1.Node{n}, time.Time{})
		got := cycle.used[n.Name]
		if len(units) > 0 || got.MilliCPU != wantCPU || got.PodSlots != wantSlots || int64(len(b.occupancy.byPod)) != wantSlots {
			t.Fatalf("usage %+v, cached members %d, groups %v", got, len(b.occupancy.byPod), units)
		}
		delete(cycle.used, n.Name) // cycle-local changes must not mutate the cache
	}
	snapshot(300, 2)
	previous := b.occupancy.byPod[p]
	snapshot(300, 2)
	if b.occupancy.byPod[p] != previous {
		t.Fatal("unchanged Pod was reaccounted")
	}
	// A replacement with the same UID can have different effective requests.
	updated := p.DeepCopy()
	updated.ResourceVersion = "2"
	updated.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("700m")
	pods[0] = updated
	snapshot(700, 2)
	if _, exists := b.occupancy.byPod[p]; exists {
		t.Fatal("stale cache entry")
	}
	ended := updated.DeepCopy()
	ended.Status.Phase = v1.PodSucceeded
	pods[0] = ended
	snapshot(0, 1)
	pods = nil
	snapshot(0, 0)
	if len(b.occupancy.byNode) > 0 {
		t.Fatal("empty node accumulation retained")
	}
}

func TestBoundUsageRefreshesCardInventory(t *testing.T) {
	b := New(&recorder{}, "mini", "nvidia.com/gpu")
	n := target("4")
	n.Status.Allocatable[podutil.ResourceMilliGPU] = resource.MustParse("1000")
	n.Status.Allocatable[podutil.ResourceGPUMemory] = resource.MustParse("80")
	n.Annotations = map[string]string{podutil.EGPUCardsAnnotation: `{"x":{"milliGPU":1000,"gpuMemory":80}}`}
	p := assumed("p", "")
	p.Spec.NodeName = n.Name
	p.Annotations[podutil.EGPUCardAnnotation] = "x"
	p.Spec.Containers = []v1.Container{{Name: "train", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
		podutil.ResourceMilliGPU: resource.MustParse("500"), podutil.ResourceGPUMemory: resource.MustParse("40"),
	}}}}
	c, _ := b.snapshot([]*v1.Pod{p}, []*v1.Node{n}, time.Time{})
	if c.cards[n.Name] == nil || (*c.cards[n.Name])[0].Free().MilliGPU != 500 {
		t.Fatal("missing bound card consumption")
	}
	replacement := n.DeepCopy()
	replacement.Annotations[podutil.EGPUCardsAnnotation] = `{"y":{"milliGPU":1000,"gpuMemory":80}}`
	c, _ = b.snapshot([]*v1.Pod{p}, []*v1.Node{replacement}, time.Time{})
	if c.cards[n.Name] != nil {
		t.Fatal("missing device was treated as available")
	}
	c, _ = b.snapshot(nil, []*v1.Node{replacement}, time.Time{})
	if c.cards[n.Name] == nil || (*c.cards[n.Name])[0].Free().MilliGPU != 1000 {
		t.Fatal("deleted Pod holds a card")
	}
}

func BenchmarkBoundUsageSnapshot(b *testing.B) {
	pods := make([]*v1.Pod, 2000)
	for i := range pods {
		p := assumed(fmt.Sprintf("p%d", i), "20")
		p.Annotations[queue.GangAnnotation] = fmt.Sprintf("group-%d", i/20)
		p.Spec.NodeName = fmt.Sprintf("n%d", i%200)
		p.Spec.Containers = []v1.Container{{Name: "train", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
			v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("1Gi"),
		}}}}
		pods[i] = p
	}
	bind := New(&recorder{}, "mini", "nvidia.com/gpu")
	for _, cold := range []bool{true, false} {
		b.Run(fmt.Sprintf("cold=%t", cold), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if cold {
					bind.occupancy = occupancy{}
				}
				bind.snapshot(pods, nil, time.Time{})
			}
		})
	}
}
