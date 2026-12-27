package binder

import (
	"fmt"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/godel-scheduler/queue"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

// Same informer workload before and after caching. One Pod changes on each
// pass. The unfinished Gang forces a fresh membership check, without API I/O.
func BenchmarkBinderReconcile(b *testing.B) {
	var nodes []*v1.Node
	for i := range 200 {
		n := target("500")
		n.Name = fmt.Sprintf("n%d", i)
		n.UID = types.UID(n.Name)
		n.Status.Allocatable[v1.ResourceCPU] = resource.MustParse("64")
		nodes = append(nodes, n)
	}
	var pods []*v1.Pod
	for i := range 2000 {
		p := assumed(fmt.Sprintf("p%d", i), "20")
		p.Annotations[queue.GangAnnotation] = fmt.Sprintf("group-%d", i/20)
		p.Spec.NodeName = nodes[i%len(nodes)].Name
		p.Spec.Containers = []v1.Container{{Name: "work", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
			v1.ResourceCPU: resource.MustParse("1"),
		}}}}
		pods = append(pods, p)
	}
	pods = append(pods, assumed("waiting", "2"))
	bind := New(&recorder{}, "mini", "nvidia.com/gpu")
	now := time.Now()
	pass := func() {
		if retry, err := bind.CheckAndBindUnits(b.Context(), pods, nodes, now); !retry || err != nil {
			b.Fatalf("expected the partial Gang to wait, got retry=%v err=%v", retry, err)
		}
	}
	pass()
	b.ReportAllocs()
	for b.Loop() {
		pods[0] = pods[0].DeepCopy()
		pass()
	}
}
