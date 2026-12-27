package gpubinpacking

import (
	"math/bits"

	"mini-scheduler/godel/pkg/framework/api"
)

// GPUBinPacking prefers the highest GPU utilization after placing the Pod.
type GPUBinPacking struct{}

var _ api.ScorePlugin = GPUBinPacking{}

func (GPUBinPacking) Name() string                                 { return "GPUBinPacking" }
func (GPUBinPacking) ConcurrentNodes() bool                        { return true }
func (GPUBinPacking) NeedsScore(pod api.Pod, hasDomains bool) bool { return pod.Requests.GPU > 0 }

func (GPUBinPacking) Score(pod api.Pod, node api.Node, used api.Resources) int64 {
	request, capacity := pod.Requests.GPU, node.Capacity.GPU
	if request <= 0 || capacity <= 0 || used.GPU < 0 || used.GPU >= capacity || request > capacity-used.GPU {
		return 0
	}
	hi, lo := bits.Mul64(uint64(used.GPU+request), 100)
	score, _ := bits.Div64(hi, lo, uint64(capacity))
	return int64(score)
}

// Save only the request. Computing the score from the effective node in
// ScoreWithState avoids a second per-node map and permits parallel scoring.
func (p GPUBinPacking) PreScore(state *api.CycleState, pod api.Pod, _ []api.NodeInfo) *api.PluginStatus {
	state.Write(p.Name(), pod)
	return nil
}

func (p GPUBinPacking) ScoreWithState(state *api.CycleState, _ api.Pod, node api.NodeInfo) (int64, *api.PluginStatus) {
	value, ok := state.Read(p.Name())
	if !ok {
		return 0, &api.PluginStatus{Code: api.PluginError, Reason: "PreScore data is missing"}
	}
	return p.Score(value.(api.Pod), node.Node, node.Used), nil
}
