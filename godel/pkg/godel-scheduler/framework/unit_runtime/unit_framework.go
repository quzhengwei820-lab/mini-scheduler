package unitruntime

import (
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/runtime"
)

type UnitFramework struct {
	locating []api.LocatingPlugin
	grouping api.GroupingPlugin
}

func NewUnitFramework(plugins ...api.Plugin) *UnitFramework {
	f := &UnitFramework{}
	for _, plugin := range plugins {
		if locator, ok := plugin.(api.LocatingPlugin); ok {
			f.locating = append(f.locating, locator)
		}
		if grouper, ok := plugin.(api.GroupingPlugin); ok && f.grouping == nil {
			f.grouping = grouper
		}
	}
	return f
}

func (f *UnitFramework) RunLocatingPlugins(state *api.CycleState, gang api.Gang, nodes []api.NodeInfo) ([]api.NodeInfo, *api.PluginStatus) {
	for _, plugin := range f.locating {
		located, status := plugin.Locating(state, gang, nodes)
		if status := runtime.Attributed(plugin, status); status != nil {
			return nil, status
		}
		nodes = located
	}
	return nodes, nil
}

func (f *UnitFramework) RunGroupingPlugin(state *api.CycleState, gang api.Gang, nodes []api.NodeInfo) ([]api.NodeGroup, *api.PluginStatus) {
	if f.grouping == nil {
		return []api.NodeGroup{{Name: "all-nodes", Nodes: nodes}}, nil
	}
	groups, status := f.grouping.Grouping(state, gang, nodes)
	return groups, runtime.Attributed(f.grouping, status)
}
