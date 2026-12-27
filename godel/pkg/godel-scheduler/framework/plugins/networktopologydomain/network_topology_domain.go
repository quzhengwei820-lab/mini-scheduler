// Package networktopologydomain packs work into topology domains with the
// least remaining capacity, preserving larger domains for later requests.
package networktopologydomain

import (
	"slices"

	"mini-scheduler/godel/pkg/framework/api"
)

type NetworkTopologyDomain struct{}

var _ api.DomainScorePlugin = NetworkTopologyDomain{}

func (NetworkTopologyDomain) Name() string                                 { return "NetworkTopologyDomain" }
func (NetworkTopologyDomain) ConcurrentNodes() bool                        { return true }
func (NetworkTopologyDomain) NeedsScore(pod api.Pod, hasDomains bool) bool { return hasDomains }

type domain struct {
	capacity, used          api.Resources
	remaining, score, count int64
}

// PreScoreDomains mirrors Godel's topology store for a single configured label.
// All siblings contribute, even those too small to fit this particular Pod.
// Recomputing at Rank time includes tentative reservations and their rollback.
func (p NetworkTopologyDomain) PreScoreDomains(state *api.CycleState, pod api.Pod, nodes []api.NodeInfo, reserved map[string]api.Resources) *api.PluginStatus {
	domains := make(map[string]*domain)
	for _, n := range nodes {
		key := n.Node.TopologyDomain
		if key == "" {
			continue
		}
		d := domains[key]
		if d == nil {
			d = &domain{}
			domains[key] = d
		}
		d.capacity = d.capacity.Add(n.Node.Capacity)
		d.used = d.used.Add(n.Used).Add(reserved[n.Node.Name])
	}
	values := make([]int64, 0, len(domains))
	// Rank each requested dimension separately before averaging. Summing
	// millicores, MiB, or cards directly would privilege larger unit counts.
	for _, amount := range []func(api.Resources) int64{
		func(r api.Resources) int64 { return r.MilliCPU },
		func(r api.Resources) int64 { return r.MemoryMiB },
		func(r api.Resources) int64 { return r.GPU },
		func(r api.Resources) int64 { return r.MilliGPU },
		func(r api.Resources) int64 { return r.GPUMemory },
	} {
		if amount(pod.Requests) <= 0 {
			continue
		}
		values = values[:0]
		for _, d := range domains {
			if capacity := amount(d.capacity); capacity > 0 {
				d.remaining = max(0, capacity-amount(d.used))
				values = append(values, d.remaining)
			} else {
				d.remaining = -1
			}
		}
		slices.Sort(values)
		values = slices.Compact(values)
		for _, d := range domains {
			if d.remaining < 0 {
				continue
			}
			score := int64(50)
			if len(values) > 1 {
				index, _ := slices.BinarySearch(values, d.remaining)
				// Reserve zero for a missing topology label.
				score = max(1, int64(100*(len(values)-1-index)/(len(values)-1)))
			}
			d.score += score
			d.count++
		}
	}
	for _, d := range domains {
		if d.count > 0 {
			d.score /= d.count
		}
	}
	state.Write(p.Name(), domains)
	return nil
}

func (p NetworkTopologyDomain) ScoreWithState(state *api.CycleState, _ api.Pod, n api.NodeInfo) (int64, *api.PluginStatus) {
	data, _ := state.Read(p.Name())
	domains, ok := data.(map[string]*domain)
	if !ok {
		return 0, &api.PluginStatus{Code: api.PluginError, Reason: "missing domain scores"}
	}
	if d := domains[n.Node.TopologyDomain]; d != nil {
		return d.score, nil
	}
	return 0, nil
}
