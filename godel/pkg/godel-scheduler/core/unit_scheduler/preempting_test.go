package unitscheduler

import (
	"slices"
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
)

func TestEGPUPreemptionRestoresExactCard(t *testing.T) {
	s := NewUnitScheduler()
	capacity := api.Resources{MilliGPU: 1000, GPUMemory: 80}
	used := api.Resources{MilliGPU: 700, GPUMemory: 50}
	cards := api.CardSet{{ID: "a", Capacity: capacity, Used: used}, {ID: "b", Capacity: capacity, Used: used}}
	original := slices.Clone(cards)
	addNode(t, s, api.Node{Name: "n", Capacity: capacity.Add(capacity), ObservedUsage: used.Add(used), Cards: &cards})
	// Total free resources already cover the request. Both cards are too
	// fragmented until one of the two victims is removed from its own card.
	incoming := api.Pod{ID: "incoming", Requests: api.Resources{MilliGPU: 600, GPUMemory: 60}}
	gang := api.Gang{ID: "train", MinMember: 1, Pods: []api.Pod{incoming}}
	request := api.Resources{MilliGPU: 400, GPUMemory: 30}
	high := api.Victim{Node: "n", Card: "a", Priority: 50, Pod: api.Pod{ID: "high", Requests: request}}
	low := api.Victim{Node: "n", Card: "b", Priority: 1, Pod: api.Pod{ID: "low", Requests: request}}
	plan, err := s.PlanPreemption(gang, 0, 100, []api.Victim{low, high}, nil)
	if err != nil || !slices.Equal(plan.Victims, []api.Victim{low}) || !slices.Equal(plan.Placements, []api.Placement{{Pod: "incoming", Node: "n", Card: "b"}}) {
		t.Fatalf("plan=%+v err=%v, want only low evicted from b", plan, err)
	}

	for _, bad := range []api.Victim{
		{Node: "n", Pod: low.Pod},
		{Node: "n", Card: "unknown", Pod: low.Pod},
		{Node: "n", Card: "a", Pod: api.Pod{ID: "large", Requests: api.Resources{MilliGPU: 800, GPUMemory: 40}}},
		{Node: "n", Card: "a", Pod: api.Pod{ID: "partial", Requests: api.Resources{MilliGPU: 100}}},
	} {
		plan, err = s.PlanPreemption(gang, 0, 100, []api.Victim{bad}, nil)
		if err == nil || len(plan.Victims) > 0 {
			t.Fatalf("bad victim %+v: plan=%+v err=%v", bad, plan, err)
		}
	}
	result, err := s.Plan(gang, 0, nil)
	if err != nil || result.Status != api.Pending || !slices.Equal(cards, original) {
		t.Fatalf("trial affected real inventory: result=%+v cards=%v err=%v", result, cards, err)
	}
}
