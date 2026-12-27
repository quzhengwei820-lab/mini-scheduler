// Package egpubinpacking places fractional requests on a single device.
package egpubinpacking

import "mini-scheduler/godel/pkg/framework/api"

type EGPUBinPacking struct{}

func (EGPUBinPacking) Name() string                                 { return "EGPUBinPacking" }
func (EGPUBinPacking) ConcurrentNodes() bool                        { return true }
func (EGPUBinPacking) NeedsScore(pod api.Pod, hasDomains bool) bool { return pod.Requests.IsEGPU() }

func (EGPUBinPacking) Filter(_ *api.CycleState, p api.Pod, n api.NodeInfo) *api.PluginStatus {
	r := p.Requests
	if r.GPU > 0 && n.Node.Capacity.IsEGPU() {
		return &api.PluginStatus{Code: api.Unschedulable, Reason: "whole GPU requests require a dedicated whole GPU pool"}
	}
	if r.IsEGPU() && !n.Node.Cards.CanFit(r) {
		return &api.PluginStatus{Code: api.Unschedulable, Reason: "no single card fits both milliGPU and GPU memory"}
	}
	return nil
}

func (EGPUBinPacking) Score(p api.Pod, n api.Node, _ api.Resources) int64 {
	if !p.Requests.IsEGPU() {
		return 0
	}
	best, ok := n.Cards.BestFit(p.Requests)
	if !ok {
		return 0
	}
	after := best.Used.Add(p.Requests)
	// Prefer partial cards over empty ones, then tighter two-dimensional fits.
	score := int64(25 * (float64(after.MilliGPU)/float64(best.Capacity.MilliGPU) + float64(after.GPUMemory)/float64(best.Capacity.GPUMemory)))
	if best.Used.IsEGPU() {
		score += 50
	}
	return score
}
