package unitscheduler

import (
	"sort"

	"mini-scheduler/godel/pkg/framework/api"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
)

func sortNodes(nodes []api.NodeInfo) {
	sort.Slice(nodes, func(i, j int) bool {
		a, b := nodes[i].Free(), nodes[j].Free()
		if a == b {
			return nodes[i].Node.Name < nodes[j].Node.Name
		}
		return lessResources(a, b)
	})
}

func sortPods(pods []podscheduler.Cycle) {
	sort.Slice(pods, func(i, j int) bool {
		a, b := pods[i], pods[j]
		if len(a.Nodes) != len(b.Nodes) {
			return len(a.Nodes) < len(b.Nodes)
		}
		if a.Pod.Requests != b.Pod.Requests {
			return lessResources(b.Pod.Requests, a.Pod.Requests)
		}
		return a.Pod.ID < b.Pod.ID
	})
}

func lessResources(a, b api.Resources) bool {
	if a.GPU != b.GPU {
		return a.GPU < b.GPU
	}
	if a.MilliGPU != b.MilliGPU {
		return a.MilliGPU < b.MilliGPU
	}
	if a.GPUMemory != b.GPUMemory {
		return a.GPUMemory < b.GPUMemory
	}
	if a.MilliCPU != b.MilliCPU {
		return a.MilliCPU < b.MilliCPU
	}
	if a.MemoryMiB != b.MemoryMiB {
		return a.MemoryMiB < b.MemoryMiB
	}
	return a.PodSlots < b.PodSlots
}
