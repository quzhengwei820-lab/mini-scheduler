package scheduler

import (
	"fmt"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/communicator"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// One changed informer Pod per pass over 200 nodes and 2000 occupants.
func BenchmarkCacheAndQueue(b *testing.B) {
	d := New(communicator.NewInMemoryCommunicator(nil), "mini", "nvidia.com/gpu", false).dataSet
	v := common.Snapshot{Now: time.Now()}
	for i := range 200 {
		name := fmt.Sprintf("n%d", i)
		n := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)}, Status: v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}, Allocatable: v1.ResourceList{v1.ResourcePods: resource.MustParse("500"), v1.ResourceCPU: resource.MustParse("64")}}}
		v.Nodes = append(v.Nodes, n)
		for j := range 10 {
			pod := fmt.Sprintf("%s-p%d", name, j)
			v.Pods = append(v.Pods, &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod, Namespace: "job", UID: types.UID(pod), ResourceVersion: "1"}, Spec: v1.PodSpec{NodeName: name, SchedulerName: "mini", Containers: []v1.Container{{Name: "work", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}}}}}})
		}
	}
	if _, _, err := d.updateCacheAndQueue(b.Context(), v); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		v.Pods[0] = v.Pods[0].DeepCopy()
		if _, _, err := d.updateCacheAndQueue(b.Context(), v); err != nil {
			b.Fatal(err)
		}
	}
}
