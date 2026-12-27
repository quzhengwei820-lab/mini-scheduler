package app_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	aio "mini-scheduler/godel/cmd/godel-aio/app"
	binder "mini-scheduler/godel/cmd/godel-binder/app"
	dispatcher "mini-scheduler/godel/cmd/godel-dispatcher/app"
	scheduler "mini-scheduler/godel/cmd/godel-scheduler/app"
	"mini-scheduler/godel/cmd/godel-scheduler/app/config"
	"mini-scheduler/godel/cmd/godel-scheduler/app/options"
	schedulerconfig "mini-scheduler/godel/pkg/godel-scheduler/apis/config"

	"github.com/spf13/cobra"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestCommands(t *testing.T) {
	for _, cmd := range []*cobra.Command{dispatcher.NewDispatcherCommand(), scheduler.NewGodelSchedulerCmd(), binder.NewGodelBinderCmd(), aio.NewAIOCommand()} {
		cmd.SetArgs([]string{"--scheduler-name=default-scheduler"})
		if err := cmd.ExecuteContext(t.Context()); err == nil {
			t.Errorf("%s accepted default-scheduler", cmd.Name())
		}
	}
	cmd := aio.NewAIOCommand()
	cmd.SetArgs([]string{"--demo", "--gpu-resource=example.org/gpu", "--scheduler-name=mini-test"})
	if err := cmd.ExecuteContext(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// The three servers share only a fake API server. Each starts its own
// informer factory and observes the preceding component's metadata patch.
func TestSplitServers(t *testing.T) {
	defaults := schedulerconfig.Default()
	p := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "work", Namespace: "demo", UID: "pod-uid", ResourceVersion: "10"}, Spec: v1.PodSpec{SchedulerName: defaults.SchedulerName}}
	n := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid"}, Status: v1.NodeStatus{
		Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
		Allocatable: v1.ResourceList{v1.ResourcePods: resource.MustParse("2")},
	}}
	client := fake.NewSimpleClientset(p, n)
	bound := make(chan *v1.Binding, 1)
	client.PrependReactor("create", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "binding" {
			return false, nil, nil
		}
		select {
		case bound <- a.(clienttesting.CreateAction).GetObject().(*v1.Binding):
		default:
		}
		return true, nil, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	servers := []options.RunFunc{dispatcher.Run, scheduler.Run, binder.Run}
	results := make(chan error, len(servers))
	for _, run := range servers {
		cc := config.Config{GodelSchedulerConfiguration: defaults, Client: client}.Complete()
		go func() { results <- run(ctx, cc) }()
	}
	select {
	case binding := <-bound:
		if binding.UID != p.UID || binding.Target.Name != n.Name {
			t.Errorf("wrong binding: %+v", binding)
		}
	case err := <-results:
		t.Fatalf("component returned before binding: %v", err)
	case <-ctx.Done():
		t.Fatalf("no binding: %v", ctx.Err())
	}
	cancel()
	for range servers {
		if err := <-results; !errors.Is(err, context.Canceled) {
			t.Errorf("server exit: %v", err)
		}
	}
	var writes []string
	for _, action := range client.Actions() {
		if verb := action.GetVerb(); verb != "watch" && verb != "list" {
			writes = append(writes, verb+"/"+action.GetSubresource())
		}
	}
	if !slices.Equal(writes, []string{"patch/", "patch/", "create/binding"}) {
		t.Fatalf("unexpected writes: %v", writes)
	}
}
