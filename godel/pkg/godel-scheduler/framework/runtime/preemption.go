package runtime

import "mini-scheduler/godel/pkg/framework/api"

type PreemptionFramework struct {
	preSearching []api.PreSearchingPlugin
	searching    []api.VictimSearchingPlugin
	sorting      []api.VictimSortingPlugin
}

func NewPreemptionFramework(plugins ...api.Plugin) *PreemptionFramework {
	f := &PreemptionFramework{}
	for _, plugin := range plugins {
		if p, ok := plugin.(api.PreSearchingPlugin); ok {
			f.preSearching = append(f.preSearching, p)
		}
		if p, ok := plugin.(api.VictimSearchingPlugin); ok {
			f.searching = append(f.searching, p)
		}
		if p, ok := plugin.(api.VictimSortingPlugin); ok {
			f.sorting = append(f.sorting, p)
		}
	}
	return f
}

func (f *PreemptionFramework) RunPreSearchingPlugins(state *api.CycleState, gang api.Gang, priority int32) *api.PluginStatus {
	for _, plugin := range f.preSearching {
		if status := Attributed(plugin, plugin.PreSearching(state, gang, priority)); status != nil {
			return status
		}
	}
	return nil
}

func (f *PreemptionFramework) RunVictimSearchingPlugins(state *api.CycleState, victim api.Victim) *api.PluginStatus {
	for _, plugin := range f.searching {
		if status := Attributed(plugin, plugin.VictimSearching(state, victim)); status != nil {
			return status
		}
	}
	return nil
}

func (f *PreemptionFramework) RunVictimSortingPlugins(state *api.CycleState, victims []api.Victim) {
	for _, plugin := range f.sorting {
		plugin.SortVictims(state, victims)
	}
}
