package podscheduler

import (
	"cmp"
	"slices"

	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/noderesourcesfit"
	frameworkruntime "mini-scheduler/godel/pkg/godel-scheduler/framework/runtime"
)

type filterResult struct {
	status                       *api.PluginStatus
	ineligible, cached, remember bool
}

// Prepare runs PreFilter and Filter against the base snapshot for one Pod.
// Provisional preemption snapshots opt out of the generation-keyed cache.
func (s *Scheduler) Prepare(pod api.Pod, nodes []api.NodeInfo, eligible func(api.Pod, api.Node) bool, stats *api.Stats, cacheable bool) (Cycle, *api.PluginStatus) {
	cycle := Cycle{Pod: pod, state: &api.CycleState{}, snapshot: nodes}
	if status := s.framework.RunPreFilterPlugins(cycle.state, pod); status != nil {
		return cycle, status
	}

	var rejected map[string]*api.PluginStatus
	if s.framework.HasPostFilterPlugins() {
		rejected = make(map[string]*api.PluginStatus)
	}
	var results []filterResult
	if workers := s.framework.FilterWorkers(len(nodes)); workers > 1 {
		// The caller's eligibility predicate has no concurrency contract.
		results = make([]filterResult, len(nodes))
		if eligible != nil {
			for i := range nodes {
				results[i].ineligible = !eligible(pod, nodes[i].Node)
			}
		}
		frameworkruntime.ForChunks(len(nodes), workers, func(_, start, end int) {
			for i := start; i < end; i++ {
				if !results[i].ineligible {
					results[i] = s.filter(&cycle, &nodes[i], cacheable)
				}
			}
		})
	}

	// One owner updates the cache and statistics. Consume results in input
	// order for stable ties, error attribution and PostFilter diagnostics.
	cycle.Nodes = make([]*api.NodeInfo, 0, len(nodes))
	for i := range nodes {
		node := &nodes[i]
		var r filterResult
		if results != nil {
			r = results[i]
		} else if eligible != nil && !eligible(pod, node.Node) {
			r.ineligible = true
		} else {
			r = s.filter(&cycle, node, cacheable)
		}
		switch {
		case r.ineligible:
			if rejected != nil {
				rejected[node.Node.Name] = &api.PluginStatus{Code: api.Unschedulable, Reason: "node is ineligible"}
			}
			continue
		case r.cached:
			stats.PruneHits++
		default:
			stats.FilterChecks++
			if r.remember {
				s.prune.record(cycle.Pod, *node, r.status)
			}
		}
		if r.status == nil {
			cycle.Nodes = append(cycle.Nodes, node)
			cycle.hasDomains = cycle.hasDomains || node.Node.TopologyDomain != ""
			continue
		}
		if r.status.Code == api.PluginError {
			return cycle, r.status
		}
		if rejected != nil {
			rejected[node.Node.Name] = r.status
		}
	}
	if len(cycle.Nodes) == 0 && rejected != nil {
		return cycle, s.framework.RunPostFilterPlugins(cycle.state, pod, rejected)
	}
	return cycle, nil
}

// filter only reads the shared snapshot, CycleState and generation cache.
func (s *Scheduler) filter(cycle *Cycle, node *api.NodeInfo, cacheable bool) filterResult {
	if cacheable && len(s.prune) != 0 {
		if status := s.prune.lookup(cycle.Pod, *node); status != nil {
			return filterResult{status: status, cached: true}
		}
	}
	plugin, status := s.framework.RunFilterPlugins(cycle.state, cycle.Pod, *node)
	// Custom filters may depend on other Pod fields or mutable state.
	_, base := plugin.(noderesourcesfit.NodeResourcesFit)
	return filterResult{status: status, remember: cacheable && base && status != nil && status.Code == api.Unschedulable}
}

// Rank rechecks branch allocations before scoring. Its PreScore state is shared
// only by this ranking attempt, so a backtrack cannot leak prepared scores.
func (s *Scheduler) Rank(cycle Cycle, reserved map[string]api.Resources) ([]*api.NodeInfo, *api.PluginStatus) {
	score := s.framework.NeedsScoring(cycle.Pod, cycle.hasDomains)
	if len(reserved) == 0 && !score {
		return cycle.Nodes, nil
	}
	feasible := make([]*api.NodeInfo, 0, len(cycle.Nodes))
	var effective []api.NodeInfo
	if score {
		effective = make([]api.NodeInfo, 0, len(cycle.Nodes))
	}
	state := cycle.state.Clone()
	for _, node := range cycle.Nodes {
		current := *node
		if used := reserved[node.Node.Name]; used != (api.Resources{}) {
			current.Used = current.Used.Add(used)
			_, status := s.framework.RunFilterPlugins(state, cycle.Pod, current)
			if status != nil {
				if status.Code == api.PluginError {
					return nil, status
				}
				continue
			}
		}
		feasible = append(feasible, node)
		if score {
			effective = append(effective, current)
		}
	}
	if len(feasible) == 0 || !score {
		return feasible, nil
	}
	if status := s.framework.RunPreScoreDomainPlugins(state, cycle.Pod, cycle.snapshot, reserved); status != nil {
		return nil, status
	}
	if status := s.framework.RunPreScorePlugins(state, cycle.Pod, effective); status != nil {
		return nil, status
	}
	totals, status := s.framework.RunScorePlugins(state, cycle.Pod, effective)
	if status != nil {
		return nil, status
	}
	// Avoid reordering a uniform or already ranked candidate list. Equal
	// scores must keep snapshot order so Gang backtracking is reproducible.
	if slices.IsSortedFunc(totals, func(a, b int64) int { return cmp.Compare(b, a) }) {
		return feasible, nil
	}
	type rankedNode struct {
		node  *api.NodeInfo
		score int64
	}
	ranked := make([]rankedNode, len(feasible))
	for i, node := range feasible {
		ranked[i] = rankedNode{node: node, score: totals[i]}
	}
	slices.SortStableFunc(ranked, func(a, b rankedNode) int { return cmp.Compare(b.score, a.score) })
	for i, entry := range ranked {
		feasible[i] = entry.node
	}
	return feasible, nil
}
