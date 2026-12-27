package integration_test

import (
	"context"
	"testing"
	"time"

	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/godel-aio"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// No hint is given to the scheduler. With no competing changes, its packing
// scores should reproduce the consolidation simulated by the rescheduler.
func TestReplacementPacking(t *testing.T) {
	for _, name := range []string{"TopologyBinPacking", "GPUBinPacking", "EGPUBinPacking"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := config.Default()
			c.Policy.Detector, c.Policy.Algorithm = name, name
			objects := demo.Objects(c)
			client := fake.NewSimpleClientset(objects...)
			f := informers.NewSharedInformerFactory(client, 0)
			rs, err := rescheduler.New(client, f, c)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer f.Shutdown()
			defer cancel()
			f.Start(ctx.Done())
			moves, err := rs.RunBatch(ctx)
			if err != nil || len(moves) == 0 {
				t.Fatalf("plan=%+v err=%v", moves, err)
			}

			view := common.Snapshot{Now: time.Now(), Changed: true}
			replaced := map[types.UID]bool{}
			expected := map[types.UID]string{}
			for _, m := range moves {
				replaced[m.Pod.UID] = true
				p := m.Pod.DeepCopy()
				p.Name += "-new"
				p.UID = types.UID(p.Name)
				p.Spec.NodeName, p.Status, p.Annotations = "", v1.PodStatus{}, nil
				view.Pods = append(view.Pods, p)
				expected[p.UID] = m.TargetNode + "/" + m.TargetCard
			}
			for _, o := range objects {
				switch v := o.(type) {
				case *v1.Node:
					view.Nodes = append(view.Nodes, v)
				case *v1.Pod:
					if !replaced[v.UID] {
						view.Pods = append(view.Pods, v)
					}
				}
			}
			client.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "binding" {
					t.Fatalf("unexpected action %v", a)
				}
				b := a.(ktesting.CreateAction).GetObject().(*v1.Binding)
				got := b.Target.Name + "/" + b.Annotations[podutil.EGPUCardAnnotation]
				if got != expected[b.UID] {
					t.Errorf("binding for %s: got %q want %q", b.UID, got, expected[b.UID])
				}
				delete(expected, b.UID)
				return true, nil, nil
			})
			scheduler := aio.New(client.CoreV1(), c.SchedulerName, c.GPUResource, false)
			if _, err := scheduler.Reconcile(ctx, view); err != nil || len(expected) > 0 {
				t.Fatalf("not bound=%v err=%v", expected, err)
			}
		})
	}
}
