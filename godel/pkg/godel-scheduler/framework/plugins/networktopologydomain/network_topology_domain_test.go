package networktopologydomain

import (
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
)

func TestRankOnlyRequestedResources(t *testing.T) {
	node := func(key string, cpu, gpu, milli, mem int64) api.NodeInfo {
		return api.NodeInfo{Node: api.Node{TopologyDomain: key, Capacity: api.Resources{MilliCPU: cpu, GPU: gpu, MilliGPU: milli, GPUMemory: mem}}}
	}
	nodes := []api.NodeInfo{
		node("a", 2000, 8, 400, 12), node("b", 6000, 2, 800, 4), node("c", 6000, 4, 400, 12), node("", 1000, 1, 200, 2),
	}
	plugin := NetworkTopologyDomain{}
	for _, tc := range []struct {
		request api.Resources
		want    [4]int64
	}{
		{api.Resources{MilliCPU: 100}, [4]int64{100, 1, 1, 0}},
		{api.Resources{GPU: 1}, [4]int64{1, 100, 50, 0}},
		{api.Resources{MilliCPU: 1, GPU: 1}, [4]int64{50, 50, 25, 0}},
		{api.Resources{MilliGPU: 100}, [4]int64{100, 1, 100, 0}},
		{api.Resources{GPUMemory: 1}, [4]int64{1, 100, 1, 0}},
		{api.Resources{MilliGPU: 100, GPUMemory: 1}, [4]int64{50, 50, 50, 0}},
		{api.Resources{PodSlots: 1}, [4]int64{}},
	} {
		state := &api.CycleState{}
		pod := api.Pod{Requests: tc.request}
		if status := plugin.PreScoreDomains(state, pod, nodes, nil); status != nil {
			t.Fatal(status)
		}
		for i, n := range nodes {
			score, status := plugin.ScoreWithState(state, pod, n)
			if status != nil || score != tc.want[i] {
				t.Errorf("request=%+v domain=%q: score=%d status=%v want=%d", tc.request, n.Node.TopologyDomain, score, status, tc.want[i])
			}
		}
	}
}

func TestEqualFreeCountsAreNeutral(t *testing.T) {
	plugin := NetworkTopologyDomain{}
	state := &api.CycleState{}
	p := api.Pod{Requests: api.Resources{GPU: 1}}
	nodes := []api.NodeInfo{
		{Node: api.Node{TopologyDomain: "a", Capacity: api.Resources{GPU: 8}}, Used: api.Resources{GPU: 6}},
		{Node: api.Node{TopologyDomain: "b", Capacity: api.Resources{GPU: 2}}},
		{Node: api.Node{TopologyDomain: "cpu-only"}},
	}
	plugin.PreScoreDomains(state, p, nodes, nil)
	for i, want := range []int64{50, 50, 0} {
		if got, err := plugin.ScoreWithState(state, p, nodes[i]); err != nil || got != want {
			t.Fatalf("domain %d: got %d err %v, want %d", i, got, err, want)
		}
	}
}
