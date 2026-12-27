package scheduler

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func indexedNode(name string) *v1.Node {
	return &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)}, Status: v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}, Allocatable: v1.ResourceList{v1.ResourcePods: resource.MustParse("500"), v1.ResourceCPU: resource.MustParse("64")}}}
}
func occupant(i int, node string) *v1.Pod {
	name := fmt.Sprintf("p%d", i)
	return &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "job", UID: types.UID(name), ResourceVersion: "1"}, Spec: v1.PodSpec{NodeName: node, SchedulerName: "mini", Containers: []v1.Container{{Name: "work", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}}}}}}
}

func TestIndexMatchesFreshAfterPodAndNodeChanges(t *testing.T) {
	newSet := func() *ScheduleDataSet {
		return New(communicator.NewInMemoryCommunicator(nil), "mini", "nvidia.com/gpu", false).dataSet
	}
	d := newSet()
	now := time.Now()
	a, b := indexedNode("a"), indexedNode("b")
	run := func(nodes []*v1.Node, pods ...*v1.Pod) {
		t.Helper()
		fresh := newSet()
		for _, ds := range []*ScheduleDataSet{d, fresh} {
			if _, _, err := ds.updateCacheAndQueue(t.Context(), common.Snapshot{Now: now, Pods: pods, Nodes: nodes}); err != nil {
				t.Fatal(err)
			}
		}
		if !reflect.DeepEqual(d.nodes, fresh.nodes) || !reflect.DeepEqual(d.queue.Ready(now), fresh.queue.Ready(now)) {
			t.Fatalf("index drift: got %+v want %+v", d.nodes, fresh.nodes)
		}
	}
	nodes := []*v1.Node{a, b}
	x, y := occupant(0, "a"), occupant(1, "")
	x.Spec.SchedulerName = "other"
	y.Annotations = map[string]string{queue.GangAnnotation: "job", queue.MinMemberAnnotation: "1", "mini-scheduler.io/pod-state": "dispatched", "mini-scheduler.io/selected-scheduler": "mini"}
	run(nodes, x, y)
	prev := d.queue.Ready(now)[0]
	run(nodes, y, x)
	if prev != d.queue.Ready(now)[0] {
		t.Fatal("rebuilt unmodified group")
	}
	x = x.DeepCopy()
	x.Spec.NodeName = "b"
	y = y.DeepCopy()
	y.Annotations[queue.GangAnnotation] = "new"
	run(nodes, x, y)
	y = y.DeepCopy()
	y.Annotations["mini-scheduler.io/pod-state"] = "assumed"
	y.Annotations["mini-scheduler.io/assumed-node"] = "a"
	y.Annotations["mini-scheduler.io/assumed-node-uid"] = "a"
	run(nodes, x, y)
	if d.nodes["a"].ObservedUsage.MilliCPU != 1000 || d.queue.Due(now) {
		t.Fatal("assumption did not replace pending work")
	}
	x = x.DeepCopy()
	x.Status.Phase = v1.PodSucceeded
	y = y.DeepCopy()
	y.Spec.NodeName = "a"
	y.ResourceVersion = "2"
	run(nodes, x, y)
	run(nodes[1:], y)
	run(nodes, y)
	run(nil)
	if len(d.observed.groups)+len(d.observed.byUID)+len(d.observed.consumers) > 0 {
		t.Fatal("deleted Pods retained")
	}
}

func TestCacheRetryAfterInvalidNodeDoesNotLoseDeltas(t *testing.T) {
	d := New(communicator.NewInMemoryCommunicator(nil), "mini", "nvidia.com/gpu", false).dataSet
	a, b := indexedNode("a"), indexedNode("b")
	view := common.Snapshot{Now: time.Now(), Nodes: []*v1.Node{a, b}}
	sync := func() error { _, _, err := d.updateCacheAndQueue(t.Context(), view); return err }
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	view.Nodes[0] = indexedNode("")
	view.Pods = []*v1.Pod{occupant(0, "b")}
	if sync() == nil {
		t.Fatal("expected invalid node to fail the partial update")
	}
	view.Nodes[0] = a
	if err := sync(); err != nil {
		t.Fatal(err)
	}
	if d.nodes["b"].ObservedUsage.MilliCPU != 1000 {
		t.Fatal("lost pod change on retry")
	}
}

func TestLocalRejectWakesOtherParkedUnitsWithBackoff(t *testing.T) {
	comm := communicator.NewInMemoryCommunicator(nil)
	d := New(comm, "mini", "nvidia.com/gpu", false).dataSet
	ctx := t.Context()
	now := time.Unix(1, 0)
	pods := []*v1.Pod{occupant(0, ""), occupant(1, "")}
	for _, p := range pods {
		if err := comm.DispatchPod(ctx, p, "mini"); err != nil {
			t.Fatal(err)
		}
	}
	d.syncPods(comm.Observe(pods), now)
	key := queue.GroupKey(pods[1])
	d.queue.Fail(key, now, false)
	d.queue.Done(queue.GroupKey(pods[0]))
	if err := comm.AssumePod(ctx, comm.Observe(pods)[0], indexedNode("a")); err != nil {
		t.Fatal(err)
	}
	if err := comm.RejectPod(ctx, comm.Observe(pods)[0]); err != nil {
		t.Fatal(err)
	}
	d.syncPods(comm.Observe(pods), now)
	if len(d.queue.Ready(now)) != 1 || len(d.queue.Ready(now.Add(time.Second))) != 2 {
		t.Fatal("local rejection must respect backoff and release parked work")
	}
}
