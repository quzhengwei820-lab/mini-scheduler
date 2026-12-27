package queue

import (
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func testPod(name string) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "test", UID: types.UID("uid-" + name)},
		Spec:       v1.PodSpec{SchedulerName: "mini-scheduler"},
	}
}

func queuedGroup(key string, priority int32) *Unit {
	p := testPod(key)
	p.Spec.Priority = &priority
	return &Unit{Key: key, MinMember: 1, Pending: map[string]Member{string(p.UID): {Pod: p}}}
}

func TestSchedulingQueuePriorityAndWaiting(t *testing.T) {
	now := time.Unix(100, 0)
	q := NewSchedulingQueue()
	low, high, waiting := queuedGroup("low", 1), queuedGroup("high", 10), queuedGroup("waiting", 100)
	waiting.MinMember = 2
	q.Sync([]*Unit{low, high, waiting}, now)
	ready := q.Ready(now)
	if len(ready) != 2 || ready[0] != high || ready[1] != low {
		t.Fatalf("ready=%v", ready)
	}
	if q.units[waiting.Key].state != queueWaiting {
		t.Fatal("incomplete Gang did not wait")
	}
	waiting = queuedGroup("waiting", 100)
	q.Sync([]*Unit{low, high, waiting}, now)
	if got := q.Ready(now); len(got) != 3 || got[0] != waiting {
		t.Fatal("Gang update did not activate")
	}
}

func TestSchedulingQueueBackoffAndEventWakeup(t *testing.T) {
	now := time.Unix(100, 0)
	q := NewSchedulingQueue()
	g := queuedGroup("g", 1)
	q.Sync([]*Unit{g}, now)
	q.Fail(g.Key, now, false)
	if q.Due(now) {
		t.Fatal("unschedulable unit immediately retried")
	}
	q.Activate(now)
	if len(q.Ready(now)) != 0 {
		t.Fatal("event bypassed backoff")
	}
	now = now.Add(time.Second)
	if !q.Due(now) || len(q.Ready(now)) != 1 {
		t.Fatal("backoff did not expire")
	}
	q.Fail(g.Key, now, true)
	q.Sync([]*Unit{g}, now)
	if len(q.Ready(now.Add(time.Second))) != 0 || len(q.Ready(now.Add(2*time.Second))) != 1 {
		t.Fatal("second failure did not double backoff")
	}
	for range 10 {
		q.Fail(g.Key, now, true)
	}
	if q.units[g.Key].retryAt.Sub(now) != 10*time.Second {
		t.Fatal("backoff not capped")
	}
}

func TestSchedulingQueueTimeoutUpdateAndDeletion(t *testing.T) {
	now := time.Unix(100, 0)
	q := NewSchedulingQueue()
	g := queuedGroup("g", 1)
	q.Sync([]*Unit{g}, now)
	q.Fail(g.Key, now, false)
	if q.Due(now.Add(59*time.Second)) || !q.Due(now.Add(60*time.Second)) {
		t.Fatal("unschedulable timeout incorrect")
	}
	if len(q.Ready(now.Add(60*time.Second))) != 1 {
		t.Fatal("timeout did not activate")
	}
	now = now.Add(60 * time.Second)
	q.Fail(g.Key, now, false)
	changed := queuedGroup("g", 2)
	q.Sync([]*Unit{changed}, now.Add(2*time.Second))
	if len(q.Ready(now.Add(2*time.Second))) != 1 {
		t.Fatal("Pod update did not activate")
	}
	q.Sync(nil, now)
	if len(q.units) != 0 || q.Due(now) {
		t.Fatal("deleted unit retained")
	}
}

func TestSchedulingQueueFIFOAndRecreatedPod(t *testing.T) {
	now := time.Unix(100, 0)
	q := NewSchedulingQueue()
	first, second := queuedGroup("z-first", 1), queuedGroup("a-second", 1)
	q.Sync([]*Unit{first}, now)
	q.Sync([]*Unit{first, second}, now.Add(time.Second))
	if q.Ready(now)[0] != first {
		t.Fatal("same priority did not preserve arrival order")
	}
	q.Fail(first.Key, now, true)
	replacement := queuedGroup(first.Key, 1)
	for key, member := range replacement.Pending {
		delete(replacement.Pending, key)
		member.Pod = member.Pod.DeepCopy()
		member.Pod.UID = "replacement-uid"
		replacement.Pending[string(member.Pod.UID)] = member
	}
	q.Sync([]*Unit{replacement}, now)
	if len(q.Ready(now)) != 1 {
		t.Fatal("new Pod inherited deleted Pod's backoff")
	}
}

func TestGroupsAccountForAssumptionsAndPreemptionPolicy(t *testing.T) {
	a, b, bound, held, gated := testPod("a"), testPod("b"), testPod("bound"), testPod("held"), testPod("gated")
	pods := []*v1.Pod{a, b, bound, held, gated}
	for _, pod := range pods {
		pod.Annotations = map[string]string{GangAnnotation: "train", MinMemberAnnotation: "3"}
	}
	bound.Spec.NodeName = "n"
	gated.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: "example.com/wait"}}
	high, low := int32(10), int32(3)
	a.Spec.Priority, b.Spec.Priority = &high, &low
	never := v1.PreemptNever
	a.Spec.PreemptionPolicy = &never

	now := time.Unix(100, 0)
	q := NewSchedulingQueue()
	confirmed := false
	assumed := func(uid types.UID) (bool, bool) { return confirmed, uid == held.UID }
	q.Sync(Groups(pods, "mini-scheduler", "nvidia.com/gpu", assumed), now)
	if q.Due(now) {
		t.Fatal("unresolved binding did not block the Gang despite enough other members")
	}
	confirmed = true
	q.Sync(Groups(pods, "mini-scheduler", "nvidia.com/gpu", assumed), now)
	ready := q.Ready(now)
	if len(ready) != 1 || ready[0].Key != "test/gang/train" || ready[0].Bound != 2 || len(ready[0].Pending) != 2 {
		t.Fatalf("expected two bound and two pending members, got %+v", ready)
	}
	if priority, allowed := PreemptorPriority(ready[0]); priority != low || allowed {
		t.Fatalf("priority=%d, allowed=%v", priority, allowed)
	}
	q.Done(ready[0].Key)
	if q.Due(now) {
		t.Fatal("completed Gang retained in the queue")
	}
}
