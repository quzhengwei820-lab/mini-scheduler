package communicator

import (
	"encoding/json"
	"testing"

	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/typed/core/v1/fake"
	clienttesting "k8s.io/client-go/testing"
)

func pendingPod() *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "p", UID: "p1", ResourceVersion: "10"},
		Spec:       v1.PodSpec{SchedulerName: "mini"},
	}
}

func TestInMemoryHandoff(t *testing.T) {
	ctx := t.Context()
	client := &fake.FakeCoreV1{Fake: &clienttesting.Fake{}}
	c := NewInMemoryCommunicator(client)
	pod := pendingPod()
	pod.Annotations = map[string]string{
		stateKey: "assumed", schedulerKey: "mini", nodeKey: "forged", nodeUIDKey: "123", "team": "blue",
	}
	node := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "target", UID: "n1"}}
	observe := func() *v1.Pod { return c.Observe([]*v1.Pod{pod})[0] }
	pending := observe()
	if len(pending.Annotations) != 1 || pending.Annotations["team"] != "blue" {
		t.Fatalf("untrusted Pod workflow state: %v", pending.Annotations)
	}
	if err := c.DispatchPod(ctx, pending, "mini"); err != nil {
		t.Fatal(err)
	}
	dispatched := observe()
	if !Dispatched(dispatched, "mini") || Dispatched(dispatched, "other") {
		t.Fatalf("wrong dispatch: %v", dispatched.Annotations)
	}
	if err := c.AssumePod(ctx, dispatched, node); err != nil {
		t.Fatal(err)
	}
	if err := c.AssumePod(ctx, dispatched, node); err == nil {
		t.Fatal("accepted a stale dispatch")
	}
	assumed := observe()
	if name, uid := Target(assumed); !Assumed(assumed, "mini") || name != node.Name || uid != node.UID {
		t.Fatalf("unexpected target: %s %s", name, uid)
	}
	if err := c.RejectPod(ctx, assumed); err != nil || !Dispatched(observe(), "mini") {
		t.Fatalf("reject failed: %v", err)
	}
	if err := c.AssumePod(ctx, observe(), node); err != nil {
		t.Fatal(err)
	}
	if err := c.BindPod(ctx, observe(), node.Name); err != nil {
		t.Fatal(err)
	}
	if len(client.Actions()) != 1 || client.Actions()[0].GetSubresource() != "binding" {
		t.Fatalf("expected only the final binding to reach the API: %v", client.Actions())
	}
	b := client.Actions()[0].(clienttesting.CreateAction).GetObject().(*v1.Binding)
	if b.UID != pod.UID || b.ResourceVersion != pod.ResourceVersion || b.Target.Name != node.Name ||
		!Assumed(observe(), "mini") || pod.Annotations[nodeKey] != "forged" {
		t.Errorf("binding or local assumption changed: %+v %v", b, pod.Annotations)
	}
}

func TestOverlayExpires(t *testing.T) {
	for _, change := range []string{"deleted", "recreated", "updated", "bound"} {
		t.Run(change, func(t *testing.T) {
			c := NewInMemoryCommunicator(nil)
			pod := pendingPod()
			if err := c.DispatchPod(t.Context(), pod, "mini"); err != nil {
				t.Fatal(err)
			}
			modified := pod.DeepCopy()
			switch change {
			case "deleted":
				c.Observe(nil)
			case "recreated":
				modified.UID = "p2"
			case "updated":
				modified.ResourceVersion = "11"
			case "bound":
				modified.Spec.NodeName = "target"
			}
			if change != "deleted" {
				c.Observe([]*v1.Pod{modified})
			}
			if Dispatched(c.Observe([]*v1.Pod{pod})[0], "mini") {
				t.Fatal("obsolete overlay survived")
			}
		})
	}
}

func TestAPIServerHandoff(t *testing.T) {
	client := &fake.FakeCoreV1{Fake: &clienttesting.Fake{}}
	c := NewAPIServerCommunicator(client)
	pod := pendingPod()
	node := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "target", UID: "n1"}}
	ctx := t.Context()
	for i, transition := range []func() error{
		func() error { return c.DispatchPod(ctx, pod, "mini") },
		func() error {
			choice := pod.DeepCopy()
			choice.Annotations[podutil.EGPUCardAnnotation] = "card-2"
			return c.AssumePod(ctx, choice, node)
		},
		func() error { return c.RejectPod(ctx, pod) },
	} {
		if err := transition(); err != nil {
			t.Fatal(err)
		}
		action := client.Actions()[i].(clienttesting.PatchAction)
		var patch struct {
			Metadata struct {
				UID             types.UID
				ResourceVersion string
				Annotations     map[string]*string
			}
		}
		if err := json.Unmarshal(action.GetPatch(), &patch); err != nil {
			t.Fatal(err)
		}
		m := patch.Metadata
		if action.GetPatchType() != types.MergePatchType || m.UID != pod.UID || m.ResourceVersion != pod.ResourceVersion {
			t.Fatalf("unguarded patch: %s", action.GetPatch())
		}
		if local := c.Observe([]*v1.Pod{pod})[0]; i == 1 && (!Assumed(local, "mini") || local.Annotations[podutil.EGPUCardAnnotation] != "card-2") {
			t.Fatal("lost the assumption while waiting for a slow informer")
		}
		// Simulate the next immutable informer object after the patch lands.
		next := pod.DeepCopy()
		next.ResourceVersion = []string{"11", "12", "13"}[i]
		if next.Annotations == nil {
			next.Annotations = map[string]string{}
		}
		for key, value := range m.Annotations {
			if value == nil {
				delete(next.Annotations, key)
			} else {
				next.Annotations[key] = *value
			}
		}
		pod = c.Observe([]*v1.Pod{next})[0]
		card := pod.Annotations[podutil.EGPUCardAnnotation]
		if i == 1 && (!Assumed(pod, "mini") || card != "card-2") || i != 1 && (!Dispatched(pod, "mini") || card != "") {
			t.Fatalf("wrong state at step %d: %v", i, pod.Annotations)
		}
	}
}
