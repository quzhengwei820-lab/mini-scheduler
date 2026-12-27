package policycontroller_test

import (
	"context"
	"testing"

	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime/registry"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/policyconfig"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/policycontroller"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// Simulate an informer update between the algorithm and the refit.
type updatingAlgorithm struct {
	api.AlgorithmPlugin
	update func()
}

func (a updatingAlgorithm) Reschedule(ctx context.Context, s *cache.ReschedulingSnapshot, d api.DetectorResult) ([]api.PodMovement, error) {
	m, err := a.AlgorithmPlugin.Reschedule(ctx, s, d)
	a.update()
	return m, err
}

func TestRefitRejectsNewTaint(t *testing.T) {
	cfg := config.Default()
	h := rescheduler.NewReschedulerForPolicy(cfg)
	policy, err := policyconfig.NewReschedulerPolicy(cfg.Policy, registry.NewInTreeRegistry(), h)
	if err != nil {
		t.Fatal(err)
	}
	c := cache.New(cfg.GPUResource)
	objects := demo.Objects(cfg)
	for _, o := range objects {
		c.Upsert(o)
	}
	policy.Algorithm = updatingAlgorithm{policy.Algorithm, func() {
		n := objects[1].(*v1.Node).DeepCopy()
		n.Spec.Taints = []v1.Taint{{Key: "dedicated", Effect: v1.TaintEffectNoSchedule}}
		c.Upsert(n)
	}}
	client := fake.NewSimpleClientset()
	pc := policycontroller.New(c, h, policy, client, false)
	if move, err := pc.RunRound(t.Context()); err == nil || move != nil || len(client.Actions()) != 0 {
		t.Fatalf("stale target reached execution: move=%+v err=%v actions=%v", move, err, client.Actions())
	}
}

func TestRefitRejectsUnrelatedTopologyChange(t *testing.T) {
	cfg := config.Default()
	cfg.Policy.Detector, cfg.Policy.Algorithm = "TopologyBinPacking", "TopologyBinPacking"
	cfg.Policy.GangCards, cfg.Policy.GangPodCards = 8, 4
	h := rescheduler.NewReschedulerForPolicy(cfg)
	policy, err := policyconfig.NewReschedulerPolicy(cfg.Policy, registry.NewInTreeRegistry(), h)
	if err != nil {
		t.Fatal(err)
	}
	c := cache.New(cfg.GPUResource)
	objects := demo.Objects(cfg)
	for _, o := range objects {
		c.Upsert(o)
	}
	other := objects[0].(*v1.Node).DeepCopy()
	other.Name, other.UID = "node-d", "node-d"
	other.Labels[cfg.Policy.TopologyKey] = "leaf-3"
	c.Upsert(other)
	policy.Algorithm = updatingAlgorithm{policy.Algorithm, func() {
		changed := other.DeepCopy()
		changed.Labels[cfg.Policy.TopologyKey] = "leaf-1"
		c.Upsert(changed)
	}}
	client := fake.NewSimpleClientset()
	pc := policycontroller.New(c, h, policy, client, false)
	if moves, err := pc.RunBatch(t.Context()); err == nil || moves != nil || len(client.Actions()) != 0 {
		t.Fatalf("stale domain plan reached execution: moves=%+v err=%v actions=%v", moves, err, client.Actions())
	}
}
