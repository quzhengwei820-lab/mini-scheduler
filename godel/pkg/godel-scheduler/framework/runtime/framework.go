package runtime

import "mini-scheduler/godel/pkg/framework/api"

type Framework struct {
	workers            int
	parallelFilters    bool
	requirements       []scoreRequirement
	unconditionalScore bool
	preFilters         []api.PreFilterPlugin
	filters            []api.FilterPlugin
	postFilters        []api.PostFilterPlugin
	preScores          []api.PreScorePlugin
	scorers            []api.Plugin
}

func New(plugins ...api.Plugin) *Framework {
	f := &Framework{parallelFilters: true}
	for _, plugin := range plugins {
		if p, ok := plugin.(api.PreFilterPlugin); ok {
			f.preFilters = append(f.preFilters, p)
		}
		if p, ok := plugin.(api.FilterPlugin); ok {
			f.filters = append(f.filters, p)
			f.parallelFilters = f.parallelFilters && concurrent(p)
		}
		if p, ok := plugin.(api.PostFilterPlugin); ok {
			f.postFilters = append(f.postFilters, p)
		}
		p, prepare := plugin.(api.PreScorePlugin)
		if prepare {
			f.preScores = append(f.preScores, p)
		}
		_, stateless := plugin.(api.ScorePlugin)
		_, stateful := plugin.(api.StatefulScorePlugin)
		if prepare || stateless || stateful {
			if req, ok := plugin.(scoreRequirement); ok {
				f.requirements = append(f.requirements, req)
			} else {
				f.unconditionalScore = true
			}
		}
		if stateless || stateful {
			f.scorers = append(f.scorers, plugin)
		}
	}
	return f
}

func Attributed(plugin api.Plugin, status *api.PluginStatus) *api.PluginStatus {
	if status.IsSuccess() {
		return nil
	}
	result := *status
	result.Plugin = plugin.Name()
	return &result
}

func (f *Framework) RunPreFilterPlugins(state *api.CycleState, pod api.Pod) *api.PluginStatus {
	for _, plugin := range f.preFilters {
		if status := Attributed(plugin, plugin.PreFilter(state, pod)); status != nil {
			return status
		}
	}
	return nil
}

// RunFilterPlugins returns the first plugin that rejects a node.
func (f *Framework) RunFilterPlugins(state *api.CycleState, pod api.Pod, node api.NodeInfo) (api.FilterPlugin, *api.PluginStatus) {
	for _, plugin := range f.filters {
		if status := Attributed(plugin, plugin.Filter(state, pod, node)); status != nil {
			return plugin, status
		}
	}
	return nil, nil
}

func (f *Framework) RunPostFilterPlugins(state *api.CycleState, pod api.Pod, rejected map[string]*api.PluginStatus) *api.PluginStatus {
	for _, plugin := range f.postFilters {
		if status := Attributed(plugin, plugin.PostFilter(state, pod, rejected)); status != nil {
			return status
		}
	}
	return nil
}

func (f *Framework) HasPostFilterPlugins() bool { return len(f.postFilters) > 0 }

func (f *Framework) HasScoring() bool { return len(f.preScores)+len(f.scorers) > 0 }

// A scoreRequirement permits skipping the entire scoring phase only if every
// configured PreScore and Score plugin promises a neutral result.
type scoreRequirement interface {
	NeedsScore(pod api.Pod, hasDomains bool) bool
}

func (f *Framework) NeedsScoring(pod api.Pod, hasDomains bool) bool {
	if f.unconditionalScore {
		return true
	}
	for _, req := range f.requirements {
		if req.NeedsScore(pod, hasDomains) {
			return true
		}
	}
	return false
}
