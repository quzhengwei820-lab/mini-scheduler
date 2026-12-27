// Package unitscheduler plans placements for groups of unbound Kubernetes Pods.
package unitscheduler

import (
	"fmt"
	"sync"

	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/cache"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
	unitruntime "mini-scheduler/godel/pkg/godel-scheduler/framework/unit_runtime"
)

const searchLimit = 10_000

// Scheduler plans placements against a versioned node snapshot.
type Scheduler struct {
	mu        sync.Mutex
	cache     cache.Cache
	pods      *podscheduler.Scheduler
	framework *unitruntime.UnitFramework
}

// NewUnitScheduler registers plugins at the extension points implemented by their types.
func NewUnitScheduler(plugins ...api.Plugin) *Scheduler {
	return &Scheduler{
		cache: cache.New(), pods: podscheduler.NewPodScheduler(plugins...),
		framework: unitruntime.NewUnitFramework(plugins...),
	}
}

// SetParallelism applies to node evaluation only. Planning and reservations
// are still serialized, so sibling groups cannot overcommit a node.
func (s *Scheduler) SetParallelism(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pods.SetParallelism(n)
}

func (s *Scheduler) UpsertNode(node api.Node) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cache.UpsertNode(node)
}

// DeleteNode removes a node from planning and clears its cached rejections.
func (s *Scheduler) DeleteNode(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cache.DeleteNode(name)
	s.pods.ForgetNode(name)
}

// Plan computes placements for unbound members. The caller counts active
// bound members separately and owns binding and resource reservations.
func (s *Scheduler) Plan(gang api.Gang, alreadyBound int, eligible func(api.Pod, api.Node) bool) (api.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := validateGang(gang); err != nil {
		return api.Result{}, err
	}
	if alreadyBound < 0 {
		return api.Result{}, fmt.Errorf("alreadyBound must be non-negative")
	}
	return s.plan(gang, alreadyBound, eligible)
}

func validateGang(gang api.Gang) (map[string]api.Pod, error) {
	if gang.ID == "" || gang.MinMember < 1 {
		return nil, fmt.Errorf("gang ID and a positive minMember are required")
	}
	pods := make(map[string]api.Pod, len(gang.Pods))
	for _, pod := range gang.Pods {
		if pod.ID == "" || !pod.Requests.Valid() {
			return nil, fmt.Errorf("invalid Pod: %+v", pod)
		}
		if _, ok := pods[pod.ID]; ok {
			return nil, fmt.Errorf("duplicate Pod %q", pod.ID)
		}
		pods[pod.ID] = pod
	}
	if gang.Tree != nil {
		if err := validateTree(gang.Tree, pods); err != nil {
			return nil, err
		}
	}
	return pods, nil
}

func (s *Scheduler) snapshot() []api.NodeInfo {
	var nodes []api.NodeInfo
	s.cache.RangeSnapshot(func(node api.Node, used api.Resources, generation int64) {
		nodes = append(nodes, api.NodeInfo{Node: node, Used: used, Generation: generation})
	})
	sortNodes(nodes)
	return nodes
}

func (s *Scheduler) plan(gang api.Gang, alreadyBound int, eligible func(api.Pod, api.Node) bool) (api.Result, error) {
	result := api.Result{Status: api.Pending, AlreadyBound: alreadyBound, Remaining: len(gang.Pods)}
	need := max(0, gang.MinMember-alreadyBound)
	if gang.Tree == nil && len(gang.Pods) < need {
		result.Reason = "waiting for minMember Pods"
		return result, nil
	}
	result.Stats.SnapshotUpserts, result.Stats.SnapshotDeletes = s.cache.SyncSnapshot()
	return s.searchGroups(gang, need, eligible, s.snapshot(), result, true)
}

func (s *Scheduler) searchGroups(gang api.Gang, need int, eligible func(api.Pod, api.Node) bool, nodes []api.NodeInfo, result api.Result, normal bool) (api.Result, error) {
	state := &api.CycleState{}
	located, status := s.framework.RunLocatingPlugins(state, gang, nodes)
	if status != nil {
		result.Reason = status.Reason
		return result, pluginError("locating", status)
	}
	groups, status := s.framework.RunGroupingPlugin(state, gang, located)
	if status != nil {
		result.Reason = status.Reason
		return result, pluginError("grouping", status)
	}
	result.Reason = "too few members have feasible nodes"
	for _, group := range groups {
		candidates, err := s.preparePods(gang.Pods, group.Nodes, eligible, &result.Stats, normal)
		if err != nil {
			return api.Result{}, err
		}
		if gang.Tree == nil && len(candidates) < need {
			continue
		}
		search := gangSearch{pods: s.pods, reserved: make(map[string]api.Resources), stats: &result.Stats}
		var fits bool
		if gang.Tree == nil {
			sortPods(candidates)
			fits, err = search.placeMin(candidates, need, complete)
		} else {
			// Only accepted leaves may receive additional Pods after the
			// complete hierarchy reaches its minimum.
			fits, candidates, err = search.placeTree(gang.Tree, candidates)
		}
		if err != nil {
			return api.Result{}, err
		}
		if search.exhausted {
			result.Reason = "search budget exhausted"
			return result, nil
		}
		if !fits {
			result.Reason = "cannot place minMember Pods together"
			continue
		}
		if normal && len(candidates) > 0 {
			if err := search.placeRemaining(candidates); err != nil {
				return api.Result{}, err
			}
		}
		result.Status, result.Reason = api.Scheduled, ""
		result.Placements = search.plan
		result.Remaining -= len(search.plan)
		return result, nil
	}
	if (gang.Tree == nil && need == 0) || gang.Tree.Satisfied(nil) {
		result.Status, result.Reason = api.Scheduled, ""
	}
	return result, nil
}

func (s *Scheduler) preparePods(pods []api.Pod, nodes []api.NodeInfo, eligible func(api.Pod, api.Node) bool, stats *api.Stats, normal bool) ([]podscheduler.Cycle, error) {
	candidates := make([]podscheduler.Cycle, 0, len(pods))
	for _, pod := range pods {
		cycle, status := s.pods.Prepare(pod, nodes, eligible, stats, normal)
		if err := pluginError("filter", status); err != nil {
			return nil, err
		}
		if status == nil && len(cycle.Nodes) > 0 {
			candidates = append(candidates, cycle)
		}
	}
	return candidates, nil
}

func pluginError(stage string, status *api.PluginStatus) error {
	if status == nil || status.Code != api.PluginError {
		return nil
	}
	return fmt.Errorf("%s plugin %q: %s", stage, status.Plugin, status.Reason)
}
