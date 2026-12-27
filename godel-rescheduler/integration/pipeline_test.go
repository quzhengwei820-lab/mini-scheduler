package integration_test

import (
	"context"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/godel-aio"
)

func TestDryRunThenScheduleReplacement(t *testing.T) {
	cfg := config.Default()
	objects := demo.Objects(cfg)
	client := fake.NewSimpleClientset(objects...)
	factory := informers.NewSharedInformerFactory(client, 0)
	rs, err := rescheduler.New(client, factory, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer factory.Shutdown()
	defer cancel()
	factory.Start(ctx.Done())
	move, err := rs.RunOnce(ctx)
	if err != nil || move == nil || move.PreviousNode != "node-a" || move.TargetNode != "node-b" {
		t.Fatalf("movement=%+v, err=%v", move, err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "list" && action.GetVerb() != "watch" {
			t.Fatalf("dry-run issued %s on %s", action.GetVerb(), action.GetResource())
		}
	}

	// Simulate a ReplicaSet replacement. The scheduler receives only a fresh
	// cluster snapshot, so the proposed target has no reserved capacity.
	replacement := move.Pod.DeepCopy()
	replacement.Name, replacement.UID, replacement.ResourceVersion = "worker-new", "new-uid", "2"
	replacement.Spec.NodeName, replacement.Status = "", v1.PodStatus{}
	background := objects[2].(*v1.Pod).DeepCopy()
	background.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("4")
	temporary := background.DeepCopy()
	temporary.Name, temporary.UID, temporary.Spec.NodeName = "temporary", "temporary-uid", "node-b"
	view := common.Snapshot{
		Nodes: []*v1.Node{objects[0].(*v1.Node), objects[1].(*v1.Node)},
		Pods:  []*v1.Pod{background, replacement, temporary},
		Now:   time.Now(), Changed: true,
	}

	var bindings []*v1.Binding
	client.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "binding" {
			t.Fatalf("unexpected subresource %q", a.GetSubresource())
		}
		bindings = append(bindings, a.(ktesting.CreateAction).GetObject().(*v1.Binding))
		return true, nil, nil
	})
	scheduler := aio.New(client.CoreV1(), cfg.SchedulerName, cfg.GPUResource, false)
	if _, err := scheduler.Reconcile(ctx, view); err != nil || len(bindings) != 0 {
		t.Fatalf("both nodes full: bindings=%v, err=%v", bindings, err)
	}
	view.Pods = []*v1.Pod{background, replacement}
	view.Now = view.Now.Add(time.Second)
	if _, err := scheduler.Reconcile(ctx, view); err != nil || len(bindings) != 1 ||
		bindings[0].UID != replacement.UID || bindings[0].Target.Name != "node-b" {
		t.Fatalf("node-b freed: bindings=%v, err=%v", bindings, err)
	}
}
