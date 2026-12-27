package unitscheduler

import (
	"slices"

	"mini-scheduler/godel/pkg/framework/api"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
)

type gangSearch struct {
	pods      *podscheduler.Scheduler
	reserved  map[string]api.Resources
	cards     map[string]*api.CardSet
	plan      []api.Placement
	stats     *api.Stats
	exhausted bool
}

// rank overlays this search branch's private card inventories before running
// Filter and Score. No sibling branch or other unit sees the temporary claims.
func (s *gangSearch) rank(cycle podscheduler.Cycle) ([]*api.NodeInfo, error) {
	if cycle.Pod.Requests.IsEGPU() && len(s.cards) > 0 {
		cycle.Nodes = slices.Clone(cycle.Nodes)
		for i, node := range cycle.Nodes {
			if cards, ok := s.cards[node.Node.Name]; ok {
				local := *node
				local.Node.Cards = cards
				cycle.Nodes[i] = &local
			}
		}
	}
	nodes, status := s.pods.Rank(cycle, s.reserved)
	return nodes, pluginError("rank", status)
}

func choices(p api.Pod, n api.Node) []api.Card {
	if !p.Requests.IsEGPU() {
		return []api.Card{{}}
	}
	return n.Cards.Candidates(p.Requests)
}

func complete() (bool, error) { return true, nil }

// continueWith tests the next required sibling while these reservations are
// still provisional. If it fails, retry this leaf's alternative nodes or cards.
func (s *gangSearch) placeMin(candidates []podscheduler.Cycle, need int, continueWith func() (bool, error)) (bool, error) {
	if need == 0 {
		return continueWith()
	}
	if len(candidates) < need {
		return false, nil
	}
	if s.stats.SearchSteps >= searchLimit {
		s.exhausted = true
		return false, nil
	}
	s.stats.SearchSteps++
	next := candidates[0]
	nodes, err := s.rank(next)
	if err != nil {
		return false, err
	}
	for _, node := range nodes {
		name := node.Node.Name
		previous, reserved := s.reserved[name]
		previousCards := s.cards[name]
		for _, card := range choices(next.Pod, node.Node) {
			s.reserve(next.Pod, node.Node, card.ID)
			fits, err := s.placeMin(candidates[1:], need-1, continueWith)
			if fits || err != nil {
				return fits, err
			}
			if reserved {
				s.reserved[name] = previous
			} else {
				delete(s.reserved, name)
			}
			if previousCards != nil {
				s.cards[name] = previousCards
			} else {
				delete(s.cards, name)
			}
			s.plan = s.plan[:len(s.plan)-1]
			if s.exhausted {
				return false, nil
			}
		}
	}
	return s.placeMin(candidates[1:], need, continueWith)
}

func (s *gangSearch) placeRemaining(candidates []podscheduler.Cycle) error {
	placed := make(map[string]bool, len(s.plan))
	for _, p := range s.plan {
		placed[p.Pod] = true
	}
	for _, candidate := range candidates {
		if placed[candidate.Pod.ID] {
			continue
		}
		nodes, err := s.rank(candidate)
		if err != nil {
			return err
		}
		for _, n := range nodes {
			if cards := choices(candidate.Pod, n.Node); len(cards) > 0 {
				s.reserve(candidate.Pod, n.Node, cards[0].ID)
				break
			}
		}
	}
	return nil
}

func (s *gangSearch) reserve(pod api.Pod, node api.Node, card string) {
	if card != "" {
		if s.cards == nil {
			s.cards = make(map[string]*api.CardSet)
		}
		// The ID came directly from this immutable inventory's Candidates.
		s.cards[node.Name], _ = node.Cards.WithUsage(card, pod.Requests)
	}
	s.reserved[node.Name] = s.reserved[node.Name].Add(pod.Requests)
	s.plan = append(s.plan, api.Placement{Pod: pod.ID, Node: node.Name, Card: card})
}
