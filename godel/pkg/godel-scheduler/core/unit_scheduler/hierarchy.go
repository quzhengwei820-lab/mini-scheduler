package unitscheduler

import (
	"fmt"

	"mini-scheduler/godel/pkg/framework/api"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
)

// Plan is also callable without the scheduling queue. Reject aliases and
// cycles here so that no Pod can be counted twice in the same plan.
func validateTree(root *api.GangGroup, pods map[string]api.Pod) error {
	groups := make(map[*api.GangGroup]bool)
	members := make(map[string]bool, len(pods))
	var visit func(*api.GangGroup) error
	visit = func(g *api.GangGroup) error {
		if g == nil || groups[g] || g.MinMember < 1 || g.Bound < 0 {
			return fmt.Errorf("invalid or repeated group in Gang %q", root.ID)
		}
		groups[g] = true
		if len(g.Children) != 0 && (g.Bound != 0 || len(g.Pods) != 0) {
			return fmt.Errorf("group %q mixes child groups and Pods", g.ID)
		}
		for _, id := range g.Pods {
			if _, ok := pods[id]; !ok || members[id] {
				return fmt.Errorf("unknown or repeated Pod %q in group %q", id, g.ID)
			}
			members[id] = true
		}
		for _, child := range g.Children {
			if err := visit(child); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(root); err != nil {
		return err
	}
	if len(members) != len(pods) {
		return fmt.Errorf("missing Pod membership in Gang %q", root.ID)
	}
	return nil
}

// A levelUnit is private to one NodeGroup attempt. Only feasible children are
// included. Bound children already count towards their parent's minimum.
type levelUnit struct {
	need     int
	admitted bool
	pods     []podscheduler.Cycle
	children []*levelUnit
}

func prepareLSU(g *api.GangGroup, byID map[string]podscheduler.Cycle) *levelUnit {
	u := &levelUnit{need: max(0, g.MinMember-g.Bound)}
	if len(g.Children) == 0 {
		for _, uid := range g.Pods {
			if c, ok := byID[uid]; ok {
				u.pods = append(u.pods, c)
			}
		}
		if len(u.pods) < u.need {
			return nil
		}
		sortPods(u.pods)
	} else {
		for _, child := range g.Children {
			if sub := prepareLSU(child, byID); sub != nil {
				u.children = append(u.children, sub)
				if sub.admitted && u.need > 0 {
					u.need--
				}
			}
		}
		if len(u.children) < g.MinMember {
			return nil
		}
	}
	u.admitted = u.need == 0
	return u
}

func (s *gangSearch) placeTree(tree *api.GangGroup, candidates []podscheduler.Cycle) (bool, []podscheduler.Cycle, error) {
	byID := make(map[string]podscheduler.Cycle, len(candidates))
	for _, c := range candidates {
		byID[c.Pod.ID] = c
	}
	root := prepareLSU(tree, byID)
	if root == nil {
		return false, nil, nil
	}
	if ok, err := s.scheduleLSU(root, complete); !ok || err != nil {
		return false, nil, err
	}

	// Once every required path is admitted, try complete additional children
	// before any individual surplus Pods can consume a sibling's capacity.
	var surplus []podscheduler.Cycle
	err := s.expandLSU(root, &surplus)
	return true, surplus, err
}

// scheduleLSU mirrors Godel's recursive level scheduling. A parent counts
// direct child units, never the sum of their descendants' Pod counts.
func (s *gangSearch) scheduleLSU(u *levelUnit, continueWith func() (bool, error)) (bool, error) {
	if len(u.children) == 0 {
		return s.placeMin(u.pods, u.need, continueWith)
	}
	return s.placeChildren(u.children, u.need, continueWith)
}

func (s *gangSearch) placeChildren(children []*levelUnit, need int, continueWith func() (bool, error)) (bool, error) {
	for len(children) > 0 && children[0].admitted {
		children = children[1:]
	}
	if need == 0 {
		return continueWith()
	}
	if len(children) < need {
		return false, nil
	}
	child, rest := children[0], children[1:]
	fits, err := s.scheduleLSU(child, func() (bool, error) {
		ok, err := s.placeChildren(rest, need-1, continueWith)
		// Mark accepted children only when the entire continuation succeeds.
		// Otherwise placeMin unwinds every reservation, including card IDs.
		child.admitted = ok
		return ok, err
	})
	if err != nil || fits || s.exhausted {
		return fits, err
	}
	return s.placeChildren(rest, need, continueWith)
}

func (s *gangSearch) expandLSU(u *levelUnit, surplus *[]podscheduler.Cycle) error {
	if len(u.pods) > u.need {
		*surplus = append(*surplus, u.pods...)
	}
	for _, child := range u.children {
		if !child.admitted {
			ok, err := s.scheduleLSU(child, complete)
			if err != nil {
				return err
			}
			if !ok {
				if s.exhausted {
					// An optional branch cannot invalidate an admitted minimum.
					s.exhausted = false
					return nil
				}
				continue
			}
		}
		if err := s.expandLSU(child, surplus); err != nil {
			return err
		}
	}
	return nil
}
