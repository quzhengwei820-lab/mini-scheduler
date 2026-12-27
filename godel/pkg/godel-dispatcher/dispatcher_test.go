package dispatcher

import (
	"testing"

	"mini-scheduler/godel/pkg/communicator"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestDispatchOnlyManagedPendingPods(t *testing.T) {
	ctx := t.Context()
	c := communicator.NewInMemoryCommunicator(nil)
	d := New(c, "mini")
	makePod := func(name string) *v1.Pod {
		return &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: name, UID: types.UID(name), ResourceVersion: "1"},
			Spec:       v1.PodSpec{SchedulerName: "mini"},
		}
	}
	ready, gated, bound := makePod("ready"), makePod("gated"), makePod("bound")
	foreign, terminal, deleting := makePod("foreign"), makePod("terminal"), makePod("deleting")
	gated.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: "example.com/start"}}
	bound.Spec.NodeName = "target"
	foreign.Spec.SchedulerName = "default-scheduler"
	terminal.Status.Phase = v1.PodSucceeded
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	invalid := makePod("invalid")
	invalid.ResourceVersion = ""
	pods := []*v1.Pod{ready, gated, bound, foreign, terminal, deleting}
	if err := d.Dispatch(ctx, append([]*v1.Pod{invalid}, pods...)); err == nil {
		t.Fatal("expected error for missing resource version")
	}
	view := c.Observe(pods)
	for _, pod := range view {
		if communicator.Dispatched(pod, "mini") != (pod.UID == ready.UID) {
			t.Errorf("unexpected dispatch for %s: %v", pod.Name, pod.Annotations)
		}
	}
	if err := d.Dispatch(ctx, c.Observe(pods)); err != nil {
		t.Fatal(err)
	}
	if err := c.AssumePod(ctx, view[0], &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "target", UID: "n1"}}); err != nil {
		t.Fatal(err)
	}
	if err := d.Dispatch(ctx, c.Observe(pods)); err != nil || !communicator.Assumed(c.Observe(pods)[0], "mini") {
		t.Fatalf("assumed Pod was dispatched again: %v", err)
	}
}
