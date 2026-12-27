package priority

import (
	"sort"

	"mini-scheduler/godel/pkg/framework/api"
)

type LowerPriority struct{}

func (LowerPriority) Name() string { return "LowerPriority" }

func (p LowerPriority) PreSearching(state *api.CycleState, _ api.Gang, priority int32) *api.PluginStatus {
	state.Write(p.Name(), priority)
	return nil
}

func (p LowerPriority) VictimSearching(state *api.CycleState, victim api.Victim) *api.PluginStatus {
	priority, ok := state.Read(p.Name())
	if !ok {
		return &api.PluginStatus{Code: api.PluginError, Reason: "preemptor priority is missing"}
	}
	if victim.Priority >= priority.(int32) {
		return &api.PluginStatus{Code: api.Unschedulable, Reason: "victim priority is not lower"}
	}
	return nil
}

type ReprieveHigherPriority struct{}

func (ReprieveHigherPriority) Name() string { return "ReprieveHigherPriority" }

func (ReprieveHigherPriority) SortVictims(_ *api.CycleState, victims []api.Victim) {
	sort.SliceStable(victims, func(i, j int) bool {
		a, b := victims[i], victims[j]
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		return a.Pod.ID < b.Pod.ID
	})
}
