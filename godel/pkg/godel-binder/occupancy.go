package binder

import (
	"maps"
	"time"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
)

// The shared informer replaces objects on updates, including status-only
// resource changes. Reuse accounting only for the identical immutable object.
// Local writes are deliberately excluded and charged to the cycle's copy.
type occupancy struct {
	byPod      map[*v1.Pod]*boundRequest
	byNode     map[string]api.Resources
	generation uint64
}

type boundRequest struct {
	node      string
	resources api.Resources
	seen      uint64
}

func (b *Binder) snapshot(pods []*v1.Pod, nodes []*v1.Node, now time.Time) (*bindingCycle, map[string]*bindingUnit) {
	c := &bindingCycle{now: now, cards: make(map[string]*api.CardSet), nodes: make(map[string]*v1.Node, len(nodes))}
	for _, n := range nodes {
		if podutil.NodeReady(n) {
			c.nodes[n.Name] = n
			c.cards[n.Name] = podutil.Cards(n)
		}
	}
	// Only groups with a handoff can do work. Completed gangs may dominate
	// the informer view, but need no member lists or hierarchy here.
	units := make(map[string]*bindingUnit)
	o := &b.occupancy
	if o.byPod == nil {
		o.byPod = make(map[*v1.Pod]*boundRequest)
		o.byNode = make(map[string]api.Resources)
	}
	o.generation++
	count := 0
	for _, p := range pods {
		if p.Spec.NodeName == "" {
			if communicator.Assumed(p, b.name) {
				key := queue.GroupKey(p)
				if units[key] == nil {
					minimum, _ := queue.MinMember(p)
					units[key] = &bindingUnit{key: key, minMember: minimum}
				}
			}
			continue
		}
		// Terminating and foreign Pods still consume capacity until inactive.
		if !podutil.Active(p) {
			continue
		}
		count++
		entry := o.byPod[p]
		if entry == nil {
			requests, _ := podutil.PodRequests(p, b.gpu)
			entry = &boundRequest{node: p.Spec.NodeName, resources: requests}
			o.byPod[p] = entry
			o.byNode[entry.node] = o.byNode[entry.node].Add(requests)
		}
		entry.seen = o.generation
		// Reapply device usage to the latest inventory, which may have
		// changed independently of the Pod.
		if entry.resources.IsEGPU() || entry.resources.GPU > 0 {
			c.cards[entry.node] = podutil.AccountCard(c.cards[entry.node], p, entry.resources)
		}
	}
	if len(o.byPod) != count {
		for p, entry := range o.byPod {
			if entry.seen != o.generation {
				delete(o.byPod, p)
				left := o.byNode[entry.node].Sub(entry.resources)
				if left.PodSlots == 0 {
					delete(o.byNode, entry.node)
				} else {
					o.byNode[entry.node] = left
				}
			}
		}
	}
	c.used = maps.Clone(o.byNode)
	return c, units
}
