package podscheduler_test

import (
	"fmt"
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpubinpacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpushapepacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/networktopologydomain"
)

// The same built-in scoring profile runs for all workloads. A changing
// reservation map simulates a Gang branch growing one Pod at a time.
func BenchmarkPrepareRank(b *testing.B) {
	for _, tc := range []struct {
		name   string
		domain bool
		req    api.Resources
	}{
		{"CPU", false, api.Resources{MilliCPU: 1000, MemoryMiB: 1024}},
		{"Topology", true, api.Resources{MilliCPU: 1000, MemoryMiB: 1024}},
		{"GPU", false, api.Resources{GPU: 1}},
		{"EGPU", false, api.Resources{MilliGPU: 100, GPUMemory: 16}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			nodes := make([]api.NodeInfo, 200)
			cards := api.CardSet{}
			for c := range 8 {
				cards = append(cards, api.Card{ID: fmt.Sprint(c), Capacity: api.Resources{MilliGPU: 1000, GPUMemory: 80}})
			}
			for i := range nodes {
				node := &nodes[i].Node
				node.Name = fmt.Sprintf("n%d", i)
				node.Capacity = api.Resources{MilliCPU: 64000, MemoryMiB: 512 * 1024, GPU: 8}
				if tc.req.IsEGPU() {
					node.Capacity = api.Resources{MilliGPU: 8000, GPUMemory: 640}
					node.Cards = &cards
				}
				if tc.domain {
					node.TopologyDomain = fmt.Sprintf("leaf-%d", i/10)
				}
			}
			s := podscheduler.NewPodScheduler(gpubinpacking.GPUBinPacking{}, gpushapepacking.GPUShapePacking{}, networktopologydomain.NetworkTopologyDomain{})
			pod := api.Pod{ID: "task", Requests: tc.req}
			stats := &api.Stats{}
			reserved := map[string]api.Resources{}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if i%1000 == 0 {
					clear(reserved)
				}
				cycle, status := s.Prepare(pod, nodes, nil, stats, true)
				if status != nil {
					b.Fatal(status)
				}
				order, status := s.Rank(cycle, reserved)
				if status != nil || len(order) == 0 {
					b.Fatalf("no candidate: %v", status)
				}
				name := order[0].Node.Name
				reserved[name] = reserved[name].Add(tc.req)
			}
		})
	}
}
