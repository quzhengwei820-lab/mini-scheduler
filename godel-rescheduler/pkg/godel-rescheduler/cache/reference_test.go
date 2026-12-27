package cache

import (
	"fmt"
	"maps"
	"reflect"
	"sync"
	"testing"

	framework "mini-scheduler/godel/pkg/framework/api"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Full rebuild used only as the independent oracle for incremental accounting.
func referenceSnapshot(nodes map[string]*v1.Node, pods map[types.NamespacedName]*v1.Pod, gpu v1.ResourceName) *ReschedulingSnapshot {
	s := &ReschedulingSnapshot{Nodes: nodes, Pods: pods, Infos: make(map[string]framework.NodeInfo), Requests: make(map[types.UID]framework.Resources)}
	for name, n := range nodes {
		if podutil.NodeReady(n) {
			s.Infos[name] = framework.NodeInfo{Node: framework.Node{Name: name, Cards: podutil.Cards(n), Capacity: podutil.ResourceValues(n.Status.Allocatable, gpu)}}
		}
	}
	for _, p := range pods {
		if info, ok := s.Infos[p.Spec.NodeName]; ok {
			r, _ := podutil.PodRequests(p, gpu)
			s.Requests[p.UID] = r
			info.Node.Cards = podutil.AccountCard(info.Node.Cards, p, r)
			info.Used = info.Used.Add(r)
			info.Node.ObservedUsage = info.Used
			s.Infos[p.Spec.NodeName] = info
		}
	}
	return s
}

func cardNode(name string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), Annotations: map[string]string{podutil.EGPUCardsAnnotation: `{"0":{"milliGPU":1000,"gpuMemory":80},"1":{"milliGPU":1000,"gpuMemory":80}}`}},
		Status: v1.NodeStatus{
			Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
			Allocatable: v1.ResourceList{v1.ResourcePods: resource.MustParse("32"), v1.ResourceCPU: resource.MustParse("32"), podutil.ResourceMilliGPU: resource.MustParse("2000"), podutil.ResourceGPUMemory: resource.MustParse("160")},
		},
	}
}

func cardPod(name, node string) *v1.Pod {
	return &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID(name), Annotations: map[string]string{podutil.EGPUCardAnnotation: "0"}},
		Spec: v1.PodSpec{NodeName: node, Containers: []v1.Container{{Name: "main", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
			v1.ResourceCPU: resource.MustParse("1"), podutil.ResourceMilliGPU: resource.MustParse("200"), podutil.ResourceGPUMemory: resource.MustParse("10"),
		}}}}}}
}

func assertFullSnapshot(t *testing.T, s *ReschedulingSnapshot) {
	t.Helper()
	want := referenceSnapshot(s.Nodes, s.Pods, "nvidia.com/gpu")
	if !reflect.DeepEqual(s.Infos, want.Infos) || !maps.Equal(s.Requests, want.Requests) {
		t.Fatalf("incremental state diverged from full rebuild, infos %d vs %d, requests %d vs %d", len(s.Infos), len(want.Infos), len(s.Requests), len(want.Requests))
	}
}

func TestIncrementalSnapshot(t *testing.T) {
	c := NewWithParallelism("nvidia.com/gpu", 4)
	check := func() *ReschedulingSnapshot {
		t.Helper()
		s := c.UpdateSnapshot()
		assertFullSnapshot(t, s)
		return s
	}
	for i := range 96 {
		name := fmt.Sprintf("node-%d", i)
		c.Upsert(cardPod("pod-"+name, name))
		c.Upsert(cardNode(name))
	}
	original := check()
	a, b := "node-0", "node-1"
	old := original.Pods[types.NamespacedName{Namespace: "ns", Name: "pod-" + a}]
	c.Upsert(old)
	if len(c.dirty) != 0 {
		t.Fatal("resync dirtied unchanged object")
	}
	changed := old.DeepCopy()
	changed.Spec.NodeName = b
	changed.UID = "replacement"
	changed.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("3")
	c.Upsert(changed)
	c.Delete(old)
	if len(c.dirty) != 2 {
		t.Fatal("both endpoints must be invalidated")
	}
	next := check()
	if original.Infos[a].Used.MilliCPU != 1000 || next.Infos[b].Used.MilliCPU != 4000 || next.Infos["node-2"].Node.Cards != original.Infos["node-2"].Node.Cards {
		t.Fatal("touched unrelated inventory or lost replacement")
	}
	unknown := cardPod("unknown", b)
	unknown.Annotations = nil
	c.Upsert(unknown)
	if check().Infos[b].Node.Cards != nil {
		t.Fatal("unknown card must block eGPU")
	}
	done := unknown.DeepCopy()
	done.Status.Phase = v1.PodSucceeded
	c.Upsert(done)
	if check().Infos[b].Node.Cards == nil {
		t.Fatal("removing unknown consumer should restore inventory")
	}
	n := cardNode(b)
	n.Spec.Unschedulable = true
	c.Upsert(n)
	check()
	c.Delete(n)
	check()
	recreated := cardNode(b)
	recreated.UID = "new-node"
	c.Upsert(recreated)
	c.Delete(n)
	check()
	assertFullSnapshot(t, original)
}

func TestConcurrentSnapshotsAndMoves(t *testing.T) {
	c := NewWithParallelism("nvidia.com/gpu", 2)
	c.Upsert(cardNode("a"))
	c.Upsert(cardNode("b"))
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			c.Upsert(cardPod("worker", "a"))
			c.Upsert(cardPod("worker", "b"))
		}
	})
	for range 100 {
		assertFullSnapshot(t, c.UpdateSnapshot())
	}
	wg.Wait()
	assertFullSnapshot(t, c.UpdateSnapshot())
}

func TestTrialRollbackRetainsEarlierBatch(t *testing.T) {
	c := New("nvidia.com/gpu")
	first, second, third := cardPod("1", "a"), cardPod("2", "a"), cardPod("3", "a")
	for _, o := range []any{cardNode("a"), cardNode("b"), first, second, third} {
		c.Upsert(o)
	}
	s := c.UpdateSnapshot()
	trial := s.NewTrial()
	if err := trial.Move(first, "b", "1"); err != nil {
		t.Fatal(err)
	}
	trial.Commit()
	committed := trial.Clone()
	if err := trial.Move(second, "b", "1"); err != nil {
		t.Fatal(err)
	}
	if err := trial.Move(third, "a", "1"); err != nil {
		t.Fatal(err)
	}
	if err := trial.Move(first, "b", "0"); err == nil {
		t.Fatal("stale Pod should not move twice")
	}
	trial.Rollback()
	if !reflect.DeepEqual(trial.ReschedulingSnapshot, committed) {
		t.Fatal("rollback lost a prior move or retained partial assignments")
	}
	assertFullSnapshot(t, s)
}
