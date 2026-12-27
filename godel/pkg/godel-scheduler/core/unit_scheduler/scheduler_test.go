package unitscheduler

import (
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpubinpacking"
)

func plan(t *testing.T, s *Scheduler, gang api.Gang) api.Result {
	t.Helper()
	result, err := s.Plan(gang, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestGangDoesNotReturnPartialPlacement(t *testing.T) {
	s := NewUnitScheduler()
	addNode(t, s, api.Node{Name: "n1", Capacity: api.Resources{GPU: 1}})
	g := api.Gang{ID: "train", MinMember: 2, Pods: []api.Pod{
		{ID: "p1", Requests: api.Resources{GPU: 1}},
		{ID: "p2", Requests: api.Resources{GPU: 1}},
	}}
	result := plan(t, s, g)
	if result.Status != api.Pending || len(result.Placements) != 0 {
		t.Fatalf("expected no partial plan: %+v", result)
	}
	other := api.Gang{ID: "other", MinMember: 1, Pods: []api.Pod{{ID: "p3", Requests: api.Resources{GPU: 1}}}}
	if result := plan(t, s, other); result.Status != api.Scheduled {
		t.Fatalf("failed gang leaked reservations: %+v", result)
	}
	addNode(t, s, api.Node{Name: "n2", Capacity: api.Resources{GPU: 1}})
	result = plan(t, s, g)
	if result.Status != api.Scheduled || len(result.Placements) != 2 || result.Placements[0].Node == result.Placements[1].Node {
		t.Fatalf("expected two members on different nodes: %+v", result)
	}
}

func TestGangBacktracksAcrossNodeChoices(t *testing.T) {
	s := NewUnitScheduler()
	for _, name := range []string{"a", "b"} {
		addNode(t, s, api.Node{Name: name, Capacity: api.Resources{GPU: 10}})
	}
	// First fit packs 6+3 and 5+2+2, leaving the final 2 stranded.
	// A solution exists: 6+2+2 and 5+3+2.
	g := api.Gang{ID: "train", MinMember: 6}
	for i, gpu := range []int64{6, 5, 3, 2, 2, 2} {
		g.Pods = append(g.Pods, api.Pod{ID: string(rune('a' + i)), Requests: api.Resources{GPU: gpu}})
	}
	if result := plan(t, s, g); result.Status != api.Scheduled || len(result.Placements) != 6 || result.Stats.SearchSteps <= 6 {
		t.Fatalf("expected backtracking to find a placement: %+v", result)
	}
}

func TestPruningCacheReusesFailuresAndInvalidatesOnNodeChange(t *testing.T) {
	s := NewUnitScheduler()
	addNode(t, s, api.Node{Name: "small", Capacity: api.Resources{GPU: 1}})
	g := api.Gang{ID: "train", MinMember: 1, Pods: []api.Pod{{ID: "p", Requests: api.Resources{GPU: 2}}}}
	first := plan(t, s, g)
	if first.Status != api.Pending || first.Stats.FilterChecks != 1 {
		t.Fatalf("expected one actual filter check: %+v", first)
	}
	second := plan(t, s, g)
	if second.Status != api.Pending || second.Stats.PruneHits != 1 || second.Stats.FilterChecks != 0 || second.Stats.SnapshotUpserts != 0 {
		t.Fatalf("expected cached rejection and unchanged snapshot: %+v", second)
	}
	addNode(t, s, api.Node{Name: "small", Capacity: api.Resources{GPU: 2}})
	third := plan(t, s, g)
	if third.Status != api.Scheduled || third.Stats.FilterChecks != 1 || third.Stats.SnapshotUpserts != 1 || third.Stats.PruneHits != 0 {
		t.Fatalf("expected fresh filter result after node update: %+v", third)
	}
}

func TestGangWaitsForMinMemberAndPlansUpToAvailableCapacity(t *testing.T) {
	s := NewUnitScheduler()
	addNode(t, s, api.Node{Name: "n1", Capacity: api.Resources{GPU: 2}})
	g := api.Gang{ID: "train", MinMember: 2, Pods: []api.Pod{{ID: "p1", Requests: api.Resources{GPU: 1}}}}
	if result := plan(t, s, g); result.Status != api.Pending || result.Stats.FilterChecks != 0 {
		t.Fatalf("expected to wait before filtering: %+v", result)
	}
	g.Pods = append(g.Pods, api.Pod{ID: "p2", Requests: api.Resources{GPU: 1}}, api.Pod{ID: "p3", Requests: api.Resources{GPU: 1}})
	if result := plan(t, s, g); result.Status != api.Scheduled || len(result.Placements) != 2 || result.Remaining != 1 {
		t.Fatalf("expected two colocated members: %+v", result)
	}
	// The controller reports successful bindings through observed node usage and
	// supplies only the remaining unbound members on the next planning cycle.
	addNode(t, s, api.Node{Name: "n1", Capacity: api.Resources{GPU: 2}, ObservedUsage: api.Resources{GPU: 2}})
	addNode(t, s, api.Node{Name: "n2", Capacity: api.Resources{GPU: 1}})
	g.Pods = g.Pods[2:]
	result, err := s.Plan(g, 2, nil)
	if err != nil || result.Status != api.Scheduled || result.AlreadyBound != 2 || len(result.Placements) != 1 || result.Placements[0].Node != "n2" {
		t.Fatalf("expected remaining member to be placed: %+v, %v", result, err)
	}
}

func TestObservedReleaseInvalidatesResourcePruning(t *testing.T) {
	s := NewUnitScheduler()
	addNode(t, s, api.Node{Name: "n1", Capacity: api.Resources{GPU: 2}, ObservedUsage: api.Resources{GPU: 1}})
	target := api.Gang{ID: "target", MinMember: 1, Pods: []api.Pod{{ID: "target-pod", Requests: api.Resources{GPU: 2}}}}
	if result := plan(t, s, target); result.Status != api.Pending {
		t.Fatalf("expected GPU shortage: %+v", result)
	}
	addNode(t, s, api.Node{Name: "n1", Capacity: api.Resources{GPU: 2}})
	if result := plan(t, s, target); result.Status != api.Scheduled || result.Stats.PruneHits != 0 {
		t.Fatalf("expected cached shortage to expire: %+v", result)
	}
}

func TestPlanUsesObservedResourcesWithoutCommitting(t *testing.T) {
	s := NewUnitScheduler(gpubinpacking.GPUBinPacking{})
	addNode(t, s, api.Node{Name: "packed", Capacity: api.Resources{GPU: 4, PodSlots: 4}, ObservedUsage: api.Resources{GPU: 3, PodSlots: 3}})
	addNode(t, s, api.Node{Name: "empty", Capacity: api.Resources{GPU: 4, PodSlots: 4}})
	gang := api.Gang{ID: "g", MinMember: 2, Pods: []api.Pod{
		{ID: "a", Requests: api.Resources{GPU: 1, PodSlots: 1}},
		{ID: "b", Requests: api.Resources{GPU: 1, PodSlots: 1}},
	}}
	for attempt := 0; attempt < 2; attempt++ {
		result := plan(t, s, gang)
		if result.Status != api.Scheduled || len(result.Placements) != 2 {
			t.Fatalf("plan attempt %d = %+v", attempt, result)
		}
		if result.Placements[0].Node != "packed" || result.Placements[1].Node != "empty" {
			t.Fatalf("expected GPU packing within observed free capacity, got %+v", result.Placements)
		}
	}
	result, err := s.Plan(gang, 0, func(_ api.Pod, n api.Node) bool { return n.Name == "packed" })
	if err != nil || result.Status != api.Pending || len(result.Placements) != 0 {
		t.Fatalf("plan with a node filter = %+v, %v", result, err)
	}
}

func TestGPUBinPackingUsesReservationsMadeByTheCurrentGang(t *testing.T) {
	s := NewUnitScheduler(gpubinpacking.GPUBinPacking{})
	addNode(t, s, api.Node{Name: "a", Capacity: api.Resources{GPU: 4}})
	addNode(t, s, api.Node{Name: "b", Capacity: api.Resources{GPU: 4}})
	result, err := s.Plan(api.Gang{ID: "train", MinMember: 2, Pods: []api.Pod{
		{ID: "pinned", Requests: api.Resources{GPU: 1}},
		{ID: "flexible", Requests: api.Resources{GPU: 1}},
	}}, 0, func(p api.Pod, n api.Node) bool { return p.ID != "pinned" || n.Name == "b" })
	if err != nil || result.Status != api.Scheduled || len(result.Placements) != 2 ||
		result.Placements[0].Node != "b" || result.Placements[1].Node != "b" {
		t.Fatalf("both Pods should pack onto node b: %+v, %v", result, err)
	}
}

func TestGPUBinPackingIgnoresGPUForCPUOnlyPods(t *testing.T) {
	plugin := gpubinpacking.GPUBinPacking{}
	node := api.Node{Capacity: api.Resources{GPU: 8}}
	if got := plugin.Score(api.Pod{Requests: api.Resources{MilliCPU: 100}}, node, api.Resources{GPU: 7}); got != 0 {
		t.Fatalf("CPU-only pod got a GPU utilization score: %d", got)
	}
	if got := plugin.Score(api.Pod{Requests: api.Resources{GPU: 2}}, node, api.Resources{GPU: 4}); got != 75 {
		t.Fatalf("GPU utilization score = %d, want 75", got)
	}
}

func TestSchedulerSnapshotDropsDeletedNodeDuringSameSizeReplacement(t *testing.T) {
	s := NewUnitScheduler()
	addNode(t, s, api.Node{Name: "old", Capacity: api.Resources{GPU: 1}})
	gang := api.Gang{ID: "train", MinMember: 2, Pods: []api.Pod{
		{ID: "p1", Requests: api.Resources{GPU: 1}},
		{ID: "p2", Requests: api.Resources{GPU: 1}},
	}}
	plan(t, s, gang)
	s.DeleteNode("old")
	addNode(t, s, api.Node{Name: "new", Capacity: api.Resources{GPU: 1}})
	result := plan(t, s, gang)
	if result.Status != api.Pending || len(result.Placements) != 0 ||
		result.Stats.SnapshotUpserts != 1 || result.Stats.SnapshotDeletes != 1 {
		t.Fatalf("expected a snapshot with only the new node: %+v", result)
	}
}
