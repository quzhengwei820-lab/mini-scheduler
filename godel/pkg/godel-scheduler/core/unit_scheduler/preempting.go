package unitscheduler

import (
	"fmt"
	"slices"

	"mini-scheduler/godel/pkg/framework/api"
)

const maxVictimTrials = 64

// PlanPreemption tries to admit the entire minimum-sized gang on a hypothetical
// snapshot with lower-priority victims removed. It neither binds nor removes Pods.
func (s *Scheduler) PlanPreemption(gang api.Gang, alreadyBound int, priority int32, victims []api.Victim, eligible func(api.Pod, api.Node) bool) (api.PreemptionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	pods, err := validateGang(gang)
	if err != nil {
		return api.PreemptionResult{}, err
	}
	if alreadyBound < 0 {
		return api.PreemptionResult{}, fmt.Errorf("alreadyBound must be non-negative")
	}
	// The flat victim calculation subtracts Pods from MinMember. A tree
	// counts successful children instead, so never use that shortcut here.
	if gang.Tree != nil {
		return api.PreemptionResult{}, nil
	}
	need := gang.MinMember - alreadyBound
	if need <= 0 || len(gang.Pods) < need || len(victims) == 0 {
		return api.PreemptionResult{}, nil
	}
	s.cache.SyncSnapshot()
	base := s.snapshot()
	projected := slices.Clone(base)
	byName := make(map[string]int, len(base))
	for i, node := range base {
		byName[node.Node.Name] = i
	}
	candidates, status := s.pods.SearchVictims(gang, priority, victims)
	if status != nil {
		return api.PreemptionResult{Reason: status.Reason}, pluginError("victim search", status)
	}

	selected := make([]api.Victim, 0, len(candidates))
	seen := make(map[string]bool)
	for _, victim := range candidates {
		index, exists := byName[victim.Node]
		if !exists {
			continue
		}
		if _, incoming := pods[victim.Pod.ID]; incoming {
			continue
		}
		if victim.Pod.ID == "" || !victim.Pod.Requests.Valid() || seen[victim.Pod.ID] {
			return api.PreemptionResult{}, fmt.Errorf("invalid or duplicate preemption victim %q", victim.Pod.ID)
		}
		seen[victim.Pod.ID] = true
		r := victim.Pod.Requests
		if r.IsEGPU() && (r.MilliGPU <= 0 || r.MilliGPU > 1000 || r.GPUMemory <= 0 || r.GPU != 0) {
			return api.PreemptionResult{}, fmt.Errorf("invalid eGPU request for victim %q", victim.Pod.ID)
		}
		if err := adjustUsage(&projected[index], victim.Card, api.Resources{}.Sub(r)); err != nil {
			return api.PreemptionResult{}, err
		}
		selected = append(selected, victim)
	}
	if len(selected) == 0 {
		return api.PreemptionResult{}, nil
	}
	if len(selected) > maxVictimTrials {
		return api.PreemptionResult{Reason: "preemption victim search budget exhausted"}, nil
	}

	// First prove zero-victim placement is impossible against the same snapshot.
	current, err := s.tryPreemption(gang, need, eligible, base)
	if err != nil || current.Status == api.Scheduled {
		return api.PreemptionResult{}, err
	}
	if current.Reason == "search budget exhausted" {
		return api.PreemptionResult{Reason: current.Reason}, nil
	}
	plan, err := s.tryPreemption(gang, need, eligible, projected)
	if err != nil || plan.Status != api.Scheduled {
		return api.PreemptionResult{Reason: plan.Reason}, err
	}

	var necessary []api.Victim
	for _, victim := range selected {
		node := &projected[byName[victim.Node]]
		previous := *node
		if err := adjustUsage(node, victim.Card, victim.Pod.Requests); err != nil {
			return api.PreemptionResult{}, err
		}
		trial, err := s.tryPreemption(gang, need, eligible, projected)
		if err != nil {
			return api.PreemptionResult{}, err
		}
		if trial.Status == api.Scheduled {
			plan = trial
		} else if trial.Reason == "search budget exhausted" {
			return api.PreemptionResult{Reason: trial.Reason}, nil
		} else {
			*node = previous
			necessary = append(necessary, victim)
		}
	}
	used := make(map[string]bool, len(plan.Placements))
	for _, placement := range plan.Placements {
		used[placement.Node] = true
	}
	necessary = slices.DeleteFunc(necessary, func(v api.Victim) bool { return !used[v.Node] })
	if len(necessary) == 0 {
		return api.PreemptionResult{}, nil
	}
	slices.Reverse(necessary)
	return api.PreemptionResult{Placements: plan.Placements, Victims: necessary}, nil
}

// adjustUsage applies a signed change to one trial. WithUsage copies the
// affected inventory, so restoring the previous NodeInfo rolls back both
// scalar resources and card usage without touching the observed snapshot.
func adjustUsage(node *api.NodeInfo, card string, delta api.Resources) error {
	used := node.Used.Add(delta)
	if !used.Valid() {
		return fmt.Errorf("victims exceed observed resources on %q", node.Node.Name)
	}
	if delta.IsEGPU() {
		cards, ok := node.Node.Cards.WithUsage(card, delta)
		if !ok {
			return fmt.Errorf("inconsistent victim allocation on node %q card %q", node.Node.Name, card)
		}
		node.Node.Cards = cards
	}
	node.Used = used
	return nil
}

func (s *Scheduler) tryPreemption(gang api.Gang, need int, eligible func(api.Pod, api.Node) bool, base []api.NodeInfo) (api.Result, error) {
	nodes := slices.Clone(base)
	sortNodes(nodes)
	pending := api.Result{Status: api.Pending, Remaining: len(gang.Pods)}
	return s.searchGroups(gang, need, eligible, nodes, pending, false)
}
