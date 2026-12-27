package rescheduler_test

import (
	"context"
	"testing"
	"time"

	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	podutil "mini-scheduler/godel/pkg/util/pod"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func runBatch(t *testing.T, c config.GodelReschedulerConfiguration, client *fake.Clientset) ([]api.PodMovement, error) {
	t.Helper()
	f := informers.NewSharedInformerFactory(client, 0)
	rs, err := rescheduler.New(client, f, c)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer f.Shutdown()
	defer cancel()
	f.Start(ctx.Done())
	return rs.RunBatch(ctx)
}

func TestFragmentationPolicies(t *testing.T) {
	for _, tc := range []struct {
		name, policy string
		limit        int
		gang         int64
		mutate       func([]runtime.Object)
		want         int
	}{
		{"whole node", "GPUBinPacking", 1, 0, nil, 1},
		{"whole domain", "TopologyBinPacking", 2, 0, nil, 2},
		{"gang slots", "TopologyBinPacking", 2, 8, nil, 2},
		{"incomplete drain", "TopologyBinPacking", 1, 0, nil, 0},
		{"protected gang member", "TopologyBinPacking", 2, 0, func(objects []runtime.Object) {
			objects[5].(*v1.Pod).Annotations = map[string]string{"mini-scheduler.io/gang": "train"}
		}, 0},
		{"one device", "EGPUBinPacking", 1, 0, nil, 1},
		{"unknown device", "EGPUBinPacking", 1, 0, func(objects []runtime.Object) {
			objects[2].(*v1.Pod).Annotations = nil
		}, 0},
		{"insufficient device memory", "EGPUBinPacking", 1, 0, func(objects []runtime.Object) {
			objects[2].(*v1.Pod).Spec.Containers[0].Resources.Requests[podutil.ResourceGPUMemory] = resource.MustParse("61")
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := config.Default()
			c.Policy.Detector, c.Policy.Algorithm = tc.policy, tc.policy
			c.Policy.MaxMovements, c.Policy.GangCards = tc.limit, tc.gang
			if tc.gang > 0 {
				c.Policy.GangPodCards = 4
			}
			objects := demo.Objects(c)
			if tc.mutate != nil {
				tc.mutate(objects)
			}
			client := fake.NewSimpleClientset(objects...)
			moves, err := runBatch(t, c, client)
			if err != nil || len(moves) != tc.want {
				t.Fatalf("want %d movements, got %+v, err=%v", tc.want, moves, err)
			}
			var gain int64
			for i, m := range moves {
				if tc.policy == "TopologyBinPacking" && (m.PreviousDomain != "leaf-1" || m.TargetDomain != "leaf-2") {
					t.Fatalf("wrong topology %+v", m)
				}
				gain += m.GangSlotDelta
				if m.PreviousNode != []string{"node-a", "node-c"}[i] || m.TargetNode != "node-b" || m.SourceAfter.GPU != 0 {
					t.Fatalf("unexpected movement %+v", m)
				}
				if tc.policy == "EGPUBinPacking" {
					if m.PreviousCard != "0" || m.TargetCard != "0" || m.SourceAfter.IsEGPU() || m.TargetAfter.MilliGPU != 1000 || m.TargetAfter.GPUMemory != 80 {
						t.Fatalf("device projection %+v", m)
					}
				} else if m.TargetAfter.GPU != int64(8-len(moves)+i+1) {
					t.Fatalf("cumulative GPU projection %+v", m)
				}
			}
			if tc.gang > 0 && gain != 1 {
				t.Fatalf("expected one additional Gang slot, got %d", gain)
			}
			for _, a := range client.Actions() {
				if a.GetVerb() != "list" && a.GetVerb() != "watch" {
					t.Fatalf("dry-run action %v", a)
				}
			}
		})
	}
}

func TestTopologyBatchEvictions(t *testing.T) {
	for _, tc := range []struct {
		name         string
		available    int32
		deny         bool
		wantRequests int
	}{
		{"preflight keeps one available", 2, false, 0},
		{"stop on PDB denial", 3, true, 1},
		{"complete drain", 3, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := config.Default()
			c.Policy.Detector, c.Policy.Algorithm = "TopologyBinPacking", "TopologyBinPacking"
			c.DryRun, c.Once, c.Namespace = false, true, "work"
			owner := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "workers", Namespace: "work", UID: "rs"}, Status: appsv1.ReplicaSetStatus{AvailableReplicas: tc.available}}
			client := fake.NewSimpleClientset(append(demo.Objects(c), owner)...)
			n := 0
			client.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "eviction" {
					t.Fatalf("unexpected API action %v", a)
				}
				n++
				if tc.deny {
					return true, nil, apierrors.NewTooManyRequests("PDB", 0)
				}
				return true, nil, nil
			})
			moves, err := runBatch(t, c, client)
			if n != tc.wantRequests || (err == nil) != (tc.wantRequests == 2) || (tc.deny && !apierrors.IsTooManyRequests(err)) || (err != nil && len(moves) > 0) {
				t.Fatalf("evictions=%d moves=%+v error=%v", n, moves, err)
			}
		})
	}
}
