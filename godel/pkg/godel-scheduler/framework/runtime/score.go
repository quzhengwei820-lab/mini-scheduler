package runtime

import "mini-scheduler/godel/pkg/framework/api"

func (f *Framework) RunPreScoreDomainPlugins(state *api.CycleState, pod api.Pod, snapshot []api.NodeInfo, reserved map[string]api.Resources) *api.PluginStatus {
	for _, plugin := range f.scorers {
		if domain, ok := plugin.(api.DomainScorePlugin); ok {
			if status := Attributed(plugin, domain.PreScoreDomains(state, pod, snapshot, reserved)); status != nil {
				return status
			}
		}
	}
	return nil
}

func (f *Framework) RunPreScorePlugins(state *api.CycleState, pod api.Pod, nodes []api.NodeInfo) *api.PluginStatus {
	for _, plugin := range f.preScores {
		if status := Attributed(plugin, plugin.PreScore(state, pod, nodes)); status != nil {
			return status
		}
	}
	return nil
}

// RunScorePlugins scores every feasible node, normalizes each plugin's
// scores separately, and adds the resulting bounded scores by node.
func (f *Framework) RunScorePlugins(state *api.CycleState, pod api.Pod, nodes []api.NodeInfo) ([]int64, *api.PluginStatus) {
	totals := make([]int64, len(nodes))
	scores := make([]int64, len(nodes))
	hasDomains := false
	for i := range nodes {
		if nodes[i].Node.TopologyDomain != "" {
			hasDomains = true
			break
		}
	}
	for _, plugin := range f.scorers {
		// Some neutral scorers can be skipped even if another is active.
		if req, ok := plugin.(scoreRequirement); ok && !req.NeedsScore(pod, hasDomains) {
			continue
		}
		if status := f.scoreNodes(plugin, state, pod, nodes, scores); status != nil {
			return nil, status
		}
		if normalizer, ok := plugin.(api.NormalizeScorePlugin); ok {
			if status := Attributed(plugin, normalizer.NormalizeScore(state, pod, scores)); status != nil {
				return nil, status
			}
		}
		// One point of domain preference exceeds all possible node-level
		// scores combined. Nodes in the same domain still compete normally.
		weight := int64(1)
		if _, ok := plugin.(api.DomainScorePlugin); ok {
			weight += 100 * int64(len(f.scorers))
		}
		for i, score := range scores {
			totals[i] += weight * min(100, max(0, score))
		}
	}
	return totals, nil
}

// Preserve plugin ordering and run normalization once on the complete vector.
// Concurrent scorers write into disjoint ranges. The first error in input
// order wins independently of worker completion order.
func (f *Framework) scoreNodes(plugin api.Plugin, state *api.CycleState, pod api.Pod, nodes []api.NodeInfo, scores []int64) *api.PluginStatus {
	scoreRange := func(start, end int) *api.PluginStatus {
		if p, ok := plugin.(api.StatefulScorePlugin); ok {
			for i := start; i < end; i++ {
				value, status := p.ScoreWithState(state, pod, nodes[i])
				if !status.IsSuccess() {
					return Attributed(plugin, status)
				}
				scores[i] = value
			}
		} else {
			p := plugin.(api.ScorePlugin)
			for i := start; i < end; i++ {
				scores[i] = p.Score(pod, nodes[i].Node, nodes[i].Used)
			}
		}
		return nil
	}
	workers := f.workersFor(len(nodes))
	if workers == 1 || !concurrent(plugin) {
		return scoreRange(0, len(nodes))
	}
	failures := make([]*api.PluginStatus, workers)
	ForChunks(len(nodes), workers, func(worker, start, end int) {
		failures[worker] = scoreRange(start, end)
	})
	for _, status := range failures {
		if status != nil {
			return status
		}
	}
	return nil
}
