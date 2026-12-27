package rescheduler_test

import (
	"fmt"
	"testing"

	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime/registry"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/policyconfig"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

// The BinPacking cases leave a fragment too small for any movable Pod.
// GPUDrainRetry must discard 199 partial batches before the final source
// succeeds. EGPUDrain fills the move budget using partially occupied cards.
func BenchmarkRescheduler(b *testing.B) {
	for _, name := range []string{"Snapshot", "OnePodChange", "LoadBalance", "GPUBinPacking", "TopologyBinPacking", "EGPUBinPacking", "GPUDrainRetry", "EGPUDrain"} {
		b.Run(name, func(b *testing.B) {
			cfg := config.Default()
			want := 0
			switch name {
			case "Snapshot", "OnePodChange":
			case "LoadBalance":
				want = 1
			case "GPUDrainRetry":
				cfg.Policy.Detector, cfg.Policy.Algorithm = "GPUBinPacking", "GPUBinPacking"
				want = 2
			case "EGPUDrain":
				cfg.Policy.Detector, cfg.Policy.Algorithm = "EGPUBinPacking", "EGPUBinPacking"
				want = cfg.Policy.MaxMovements
			default:
				cfg.Policy.Detector, cfg.Policy.Algorithm = name, name
			}
			if name == "TopologyBinPacking" {
				cfg.Policy.GangCards, cfg.Policy.GangPodCards = 8, 4
			}
			h := rescheduler.NewReschedulerForPolicy(cfg)
			policy, err := policyconfig.NewReschedulerPolicy(cfg.Policy, registry.NewInTreeRegistry(), h)
			if err != nil {
				b.Fatal(err)
			}
			store := cache.New(cfg.GPUResource)
			objects := demo.Objects(cfg)
			var changed *v1.Pod
			for i := range 200 {
				n := objects[0].(*v1.Node).DeepCopy()
				n.Name = fmt.Sprintf("n%03d", i)
				n.UID = types.UID(n.Name)
				n.Labels["host"] = n.Name
				n.Labels[cfg.Policy.TopologyKey] = fmt.Sprintf("leaf-%d", i/10)
				alloc := n.Status.Allocatable
				alloc[v1.ResourcePods] = resource.MustParse("100")
				alloc[v1.ResourceCPU] = resource.MustParse("40")
				if i < 100 {
					alloc[v1.ResourceCPU] = resource.MustParse("22")
				}
				store.Upsert(n)
				for j := range 20 {
					p := objects[3].(*v1.Pod).DeepCopy()
					p.Name = fmt.Sprintf("%s-p%d", n.Name, j)
					p.UID = types.UID(p.Name)
					p.Spec.NodeName = n.Name
					req := p.Spec.Containers[0].Resources.Requests
					if name == "GPUDrainRetry" && j == 1 {
						if i < 199 {
							p.Spec.NodeSelector = map[string]string{"host": n.Name}
						}
					} else if j == 0 {
						switch name {
						case "GPUBinPacking", "TopologyBinPacking":
							req[cfg.GPUResource] = resource.MustParse("5")
						case "EGPUBinPacking":
							req[podutil.ResourceMilliGPU] = resource.MustParse("650")
							req[podutil.ResourceGPUMemory] = resource.MustParse("52")
						}
					} else if cfg.Policy.Algorithm != "LoadBalance" {
						p.Labels, p.Annotations = nil, nil
						delete(req, cfg.GPUResource)
						delete(req, podutil.ResourceMilliGPU)
						delete(req, podutil.ResourceGPUMemory)
					}
					store.Upsert(p)
					changed = p
				}
			}
			store.UpdateSnapshot()
			version := 1
			b.ReportAllocs()
			for b.Loop() {
				if name == "OnePodChange" {
					changed = changed.DeepCopy()
					version++
					changed.ResourceVersion = fmt.Sprint(version)
					store.Upsert(changed)
				}
				s := store.UpdateSnapshot()
				if name == "Snapshot" || name == "OnePodChange" {
					continue
				}
				d, err := policy.Detector.Detect(b.Context(), s)
				if err != nil || len(d.Pods) == 0 {
					b.Fatalf("detection: %d pods, %v", len(d.Pods), err)
				}
				m, err := policy.Algorithm.Reschedule(b.Context(), s, d)
				if err != nil || len(m) != want {
					b.Fatalf("plan: %d moves, %v", len(m), err)
				}
			}
		})
	}
}
