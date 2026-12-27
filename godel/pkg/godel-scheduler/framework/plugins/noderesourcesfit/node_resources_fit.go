package noderesourcesfit

import "mini-scheduler/godel/pkg/framework/api"

type NodeResourcesFit struct{}

const name = "NodeResourcesFit"

func (NodeResourcesFit) Name() string          { return name }
func (NodeResourcesFit) ConcurrentNodes() bool { return true }

func (NodeResourcesFit) PreFilter(state *api.CycleState, pod api.Pod) *api.PluginStatus {
	state.Write(name, pod)
	return nil
}

func (NodeResourcesFit) Filter(state *api.CycleState, pod api.Pod, node api.NodeInfo) *api.PluginStatus {
	if prepared, ok := state.Read(name); ok {
		pod = prepared.(api.Pod)
	}
	if !pod.Requests.Fits(node.Free()) {
		return &api.PluginStatus{Code: api.Unschedulable, Reason: "insufficient resources"}
	}
	return nil
}
