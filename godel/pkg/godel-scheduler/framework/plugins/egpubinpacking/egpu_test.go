package egpubinpacking

import (
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
)

func TestSelectionMatchesBacktrackingOrder(t *testing.T) {
	capacity := api.Resources{MilliGPU: 1000, GPUMemory: 80}
	cards := api.CardSet{
		{ID: "0", Capacity: capacity},
		{ID: "1", Capacity: capacity, Used: api.Resources{MilliGPU: 200, GPUMemory: 60}},
		{ID: "2", Capacity: capacity, Used: api.Resources{MilliGPU: 800, GPUMemory: 10}},
		{ID: "3", Capacity: capacity, Used: api.Resources{MilliGPU: 800, GPUMemory: 10}},
	}
	for _, inventory := range []*api.CardSet{nil, &cards} {
		for _, compute := range []int64{0, 10, 200, 801, 1000, 1001} {
			for _, memory := range []int64{0, 1, 20, 70, 80, 81} {
				req := api.Resources{MilliGPU: compute, GPUMemory: memory}
				choices := inventory.Candidates(req)
				best, ok := inventory.BestFit(req)
				if ok != (len(choices) > 0) || inventory.CanFit(req) != ok || ok && best != choices[0] {
					t.Fatalf("request %+v chosen %+v ok=%t choices=%v", req, best, ok, choices)
				}
			}
		}
	}
}
