package aio

import (
	"testing"
	"time"

	"mini-scheduler/godel/pkg/common"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/client-go/kubernetes/typed/core/v1/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestPreemptionWaitsForVictimDeletion(t *testing.T) {
	client := &fake.FakeCoreV1{Fake: &clienttesting.Fake{}}
	pipeline := New(client, "mini-scheduler", testGPU, true)
	low, high := testPod("low"), testPod("high")
	low.Spec.NodeName = "n"
	priority := int32(10)
	high.Spec.Priority = &priority
	view := common.Snapshot{Now: time.Now(), Pods: []*v1.Pod{low, high}, Nodes: []*v1.Node{testNode("n", "1")}, Changed: true}
	cycle := func() {
		t.Helper()
		if _, err := pipeline.Reconcile(t.Context(), view); err != nil {
			t.Fatal(err)
		}
		view.Now = view.Now.Add(10 * time.Second)
	}
	cycle()
	cycle()
	actions := client.Actions()
	if len(actions) != 1 || actions[0].GetSubresource() != "eviction" {
		t.Fatalf("expected only one Eviction before deletion: %v", actions)
	}
	ev := actions[0].(clienttesting.CreateAction).GetObject().(*policyv1.Eviction)
	if ev.Name != low.Name || *ev.DeleteOptions.Preconditions.UID != low.UID || *ev.DeleteOptions.Preconditions.ResourceVersion != low.ResourceVersion {
		t.Fatalf("unguarded eviction: %+v", ev)
	}
	view.Pods = []*v1.Pod{high}
	cycle()
	actions = client.Actions()
	if len(actions) != 2 || actions[1].GetSubresource() != "binding" || actions[1].(clienttesting.CreateAction).GetObject().(*v1.Binding).UID != high.UID {
		t.Fatalf("expected the high-priority binding after deletion: %v", actions)
	}
}

func TestEGPUPreemptionUsesObservedCard(t *testing.T) {
	client := &fake.FakeCoreV1{Fake: &clienttesting.Fake{}}
	pipeline := New(client, "mini-scheduler", testGPU, true)
	other := fractionalOccupant("n", "a", "700", "50")
	low := fractionalOccupant("n", "b", "700", "50")
	low.Spec.SchedulerName = "mini-scheduler"
	high := fractionalPod("high", "600", "60")
	priority := int32(10)
	high.Spec.Priority = &priority
	view := common.Snapshot{Now: time.Now(), Pods: []*v1.Pod{other, low, high}, Nodes: []*v1.Node{fractionalNode("n")}, Changed: true}
	if _, err := pipeline.Reconcile(t.Context(), view); err != nil {
		t.Fatal(err)
	}
	actions := client.Actions()
	if len(actions) != 1 || actions[0].GetSubresource() != "eviction" || actions[0].(clienttesting.CreateAction).GetObject().(*policyv1.Eviction).Name != low.Name {
		t.Fatalf("expected eviction of %s only, got %v", low.Name, actions)
	}
	view.Pods = []*v1.Pod{other, high}
	view.Now = view.Now.Add(10 * time.Second)
	if _, err := pipeline.Reconcile(t.Context(), view); err != nil {
		t.Fatal(err)
	}
	actions = client.Actions()
	if len(actions) != 2 || actions[1].GetSubresource() != "binding" {
		t.Fatalf("expected binding after eviction, got %v", actions)
	}
	binding := actions[1].(clienttesting.CreateAction).GetObject().(*v1.Binding)
	if binding.UID != high.UID || binding.Target.Name != "n" || binding.Annotations[podutil.EGPUCardAnnotation] != "b" {
		t.Fatalf("expected high bound to n/b, got %+v", binding)
	}
}
