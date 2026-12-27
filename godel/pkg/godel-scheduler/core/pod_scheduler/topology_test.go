package podscheduler_test

import (
	"slices"
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
	unitscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/unit_scheduler"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpubinpacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpushapepacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/networktopologydomain"
)

func gpuNode(name, domain string, free int64) api.NodeInfo {
	used := api.Resources{GPU: 8 - free}
	return api.NodeInfo{Node: api.Node{Name: name, TopologyDomain: domain, Capacity: api.Resources{GPU: 8}, ObservedUsage: used}, Used: used}
}

func TestDomainRankingCountsSiblingsAndRevertsBranch(t *testing.T) {
	scheduler := podscheduler.NewPodScheduler(gpubinpacking.GPUBinPacking{}, gpushapepacking.GPUShapePacking{}, networktopologydomain.NetworkTopologyDomain{})
	p := api.Pod{ID: "p", Requests: api.Resources{GPU: 2}}
	nodes := []api.NodeInfo{gpuNode("a", "rack-a", 2), gpuNode("b", "rack-b", 3), gpuNode("x", "rack-a", 1), gpuNode("y", "rack-a", 1), gpuNode("unknown", "", 2)}
	for range 2 {
		cycle, status := scheduler.Prepare(p, nodes, nil, &api.Stats{}, false)
		if status != nil || len(cycle.Nodes) != 3 {
			t.Fatalf("candidates=%v status=%v", cycle.Nodes, status)
		}
		check := func(reserved map[string]api.Resources, want string) {
			t.Helper()
			ranked, err := scheduler.Rank(cycle, reserved)
			if err != nil || len(ranked) != 3 || ranked[0].Node.Name != want || ranked[2].Node.Name != "unknown" {
				t.Fatalf("ranked %v err %v, want %q first and unknown last", ranked, err, want)
			}
		}
		// Nodes x and y cannot fit p. Their combined two free cards still
		// make rack-a larger than rack-b until siblings reserve both.
		check(nil, "b")
		check(map[string]api.Resources{"x": {GPU: 1}, "y": {GPU: 1}}, "a")
		check(nil, "b")
		slices.Reverse(nodes)
	}
}

func TestGangDomainReservationHonorsNodeConstraints(t *testing.T) {
	scheduler := unitscheduler.NewUnitScheduler(networktopologydomain.NetworkTopologyDomain{})
	for _, node := range []api.NodeInfo{gpuNode("a", "rack-a", 2), gpuNode("b", "rack-b", 3), gpuNode("x", "rack-a", 2)} {
		if err := scheduler.UpsertNode(node.Node); err != nil {
			t.Fatal(err)
		}
	}
	gang := api.Gang{ID: "batch", MinMember: 2, Pods: []api.Pod{
		{ID: "first", Requests: api.Resources{GPU: 2}}, {ID: "second", Requests: api.Resources{GPU: 2}},
	}}
	result, err := scheduler.Plan(gang, 0, func(p api.Pod, n api.Node) bool {
		if p.ID == "first" {
			return n.Name == "x"
		}
		return n.Name != "x"
	})
	want := []api.Placement{{Pod: "first", Node: "x"}, {Pod: "second", Node: "a"}}
	if err != nil || !slices.Equal(result.Placements, want) {
		t.Fatalf("result=%+v, err=%v; want %+v", result, err, want)
	}
}

func TestShapePackingPreservesFourCardBlocks(t *testing.T) {
	nodes := []api.NodeInfo{gpuNode("a", "", 4), gpuNode("b", "", 5)}
	for _, enable := range []bool{false, true} {
		plugins := []api.Plugin{gpubinpacking.GPUBinPacking{}}
		want := "a"
		if enable {
			plugins = append(plugins, gpushapepacking.GPUShapePacking{})
			want = "b"
		}
		scheduler := podscheduler.NewPodScheduler(plugins...)
		p := api.Pod{ID: "one", Requests: api.Resources{GPU: 1}}
		cycle, status := scheduler.Prepare(p, nodes, nil, &api.Stats{}, false)
		if status != nil {
			t.Fatal(status)
		}
		ranked, status := scheduler.Rank(cycle, nil)
		if status != nil || len(ranked) != 2 || ranked[0].Node.Name != want {
			t.Fatalf("shape=%v result=%v status=%v, want %s", enable, ranked, status, want)
		}
	}
}
