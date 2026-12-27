package binder

import (
	"maps"
	"slices"

	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

type bindingTree struct {
	root  *api.GangGroup
	tasks map[string]*v1.Pod
}

// Reconstruct membership from Binder's own observation. Only bound members,
// confirmed local bindings, and assumptions participate in this batch.
func (u *bindingUnit) buildTree() (*bindingTree, error) {
	nested := func(p *v1.Pod) bool {
		_, ok := p.Annotations[queue.GangPathAnnotation]
		return ok
	}
	if !slices.ContainsFunc(u.tasks, nested) && !slices.ContainsFunc(u.bound, nested) {
		return nil, nil
	}
	bound := make(map[types.UID]bool, len(u.bound))
	for _, p := range u.bound {
		bound[p.UID] = true
	}
	root, err := queue.BuildTree(slices.Concat(u.bound, u.tasks), bound)
	if err != nil {
		return nil, err
	}
	tasks := make(map[string]*v1.Pod, len(u.tasks))
	for _, p := range u.tasks {
		tasks[string(p.UID)] = p
	}
	return &bindingTree{root: root, tasks: tasks}, nil
}

type conflictCheck func(*v1.Pod, map[string]api.Resources, map[string]*api.CardSet) bool

// selectTasks runs one bottom-up Binder stage. A nil check validates the
// handoff alone. In the conflict stage, a failed child releases its private
// reservations before its next sibling is tried. CardSet values are immutable.
func (t *bindingTree) selectTasks(check conflictCheck) []*v1.Pod {
	ready := make([]*v1.Pod, 0, len(t.tasks))
	reserved := make(map[string]api.Resources)
	cards := make(map[string]*api.CardSet)
	var visit func(*api.GangGroup) bool
	visit = func(g *api.GangGroup) bool {
		start := len(ready)
		oldReserved, oldCards := reserved, cards
		if check != nil {
			reserved, cards = maps.Clone(reserved), maps.Clone(cards)
		}
		success := g.Bound
		for _, uid := range g.Pods {
			p := t.tasks[uid]
			if check == nil || check(p, reserved, cards) {
				ready = append(ready, p)
				success++
			}
		}
		for _, child := range g.Children {
			if visit(child) {
				success++
			}
		}
		if success < g.MinMember {
			ready = ready[:start]
			reserved, cards = oldReserved, oldCards
			return false
		}
		return true
	}
	visit(t.root)
	return ready
}
