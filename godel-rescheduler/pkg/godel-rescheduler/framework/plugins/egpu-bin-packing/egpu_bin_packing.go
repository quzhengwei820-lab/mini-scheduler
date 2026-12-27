// Package egpubinpacking consolidates fractional GPU allocations by physical card.
package egpubinpacking

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	framework "mini-scheduler/godel/pkg/framework/api"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
)

const Name = "EGPUBinPacking"

type EGPUBinPacking struct {
	Handle       api.ReschedulerFrameworkHandle
	MaxMovements int
}

func (*EGPUBinPacking) Name() string { return Name }

type cardRef struct {
	node, id string
}

func assigned(p *v1.Pod) cardRef {
	return cardRef{node: p.Spec.NodeName, id: p.Annotations[podutil.EGPUCardAnnotation]}
}

// A full card cannot absorb another Pod. An empty one must stay empty.
func fragments(s *cache.ReschedulingSnapshot) map[cardRef]framework.Card {
	result := make(map[cardRef]framework.Card)
	for name, info := range s.Infos {
		if info.Node.Cards == nil {
			continue
		}
		for _, card := range *info.Node.Cards {
			free := card.Free()
			if card.Used.IsEGPU() && free.MilliGPU > 0 && free.GPUMemory > 0 {
				result[cardRef{name, card.ID}] = card
			}
		}
	}
	return result
}

func (b *EGPUBinPacking) Detect(ctx context.Context, s *cache.ReschedulingSnapshot) (api.DetectorResult, error) {
	cards := fragments(s)
	var result api.DetectorResult
	for _, p := range s.Pods {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		r := s.Requests[p.UID]
		if _, ok := cards[assigned(p)]; ok && r.MilliGPU > 0 && r.GPUMemory > 0 && b.Handle.CheckMovementItem(p) {
			result.Pods = append(result.Pods, p)
		}
	}
	// Pack the most demanding Pods first, following Godel's memory-first order.
	slices.SortFunc(result.Pods, func(a, b *v1.Pod) int {
		x, y := s.Requests[a.UID], s.Requests[b.UID]
		return cmp.Or(cmp.Compare(y.GPUMemory, x.GPUMemory), cmp.Compare(y.MilliGPU, x.MilliGPU),
			cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	return result, nil
}

type pool struct{ level, accelerator string }

func poolFor(node *v1.Node) pool {
	return pool{node.Labels["nodeLevel"], node.Labels["accelerator"]}
}

type destination struct {
	cardRef
	free framework.Resources
}

func compareTargets(a, b destination) int {
	return cmp.Or(cmp.Compare(a.free.GPUMemory, b.free.GPUMemory), cmp.Compare(a.free.MilliGPU, b.free.MilliGPU),
		cmp.Compare(a.node, b.node), cmp.Compare(a.id, b.id))
}

// During a drain a card can disappear from the fragment set, but a previously
// empty or full card cannot become a target. Recheck the private card counters
// for each Pod, retaining only the tightest device per node for node filtering.
func destinations(s *cache.ReschedulingSnapshot, src cardRef, names []string, need framework.Resources) []destination {
	var targets []destination
	for _, name := range names {
		var best destination
		for _, card := range *s.Infos[name].Node.Cards {
			ref := cardRef{name, card.ID}
			if ref == src || !card.Used.IsEGPU() || !need.Fits(card.Free()) {
				continue
			}
			c := destination{ref, card.Free()}
			if best.node == "" || compareTargets(c, best) < 0 {
				best = c
			}
		}
		if best.node != "" {
			targets = append(targets, best)
		}
	}
	slices.SortFunc(targets, compareTargets)
	return targets
}

func (b *EGPUBinPacking) Reschedule(ctx context.Context, s *cache.ReschedulingSnapshot, d api.DetectorResult) ([]api.PodMovement, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.MaxMovements < 0 {
		return nil, fmt.Errorf("invalid movement limit %d", b.MaxMovements)
	}
	limit := max(1, b.MaxMovements)
	groups := make(map[cardRef][]*v1.Pod)
	for _, p := range d.Pods {
		r := s.Requests[p.UID]
		if r.MilliGPU <= 0 || r.GPUMemory <= 0 || !b.Handle.CheckMovementItem(p) {
			continue
		}
		ref := assigned(p)
		groups[ref] = append(groups[ref], p)
	}
	cards := fragments(s)
	var sources []cardRef
	for ref, pods := range groups {
		var total framework.Resources
		for _, p := range pods {
			total = total.Add(s.Requests[p.UID])
		}
		// If a protected or unknown allocation remains, this card cannot drain.
		if c, ok := cards[ref]; ok && total.Device() == c.Used.Device() {
			sources = append(sources, ref)
		}
	}
	slices.SortFunc(sources, func(a, b cardRef) int {
		x, y := cards[a].Free(), cards[b].Free()
		return cmp.Or(cmp.Compare(y.GPUMemory, x.GPUMemory), cmp.Compare(y.MilliGPU, x.MilliGPU),
			cmp.Compare(a.node, b.node), cmp.Compare(a.id, b.id))
	})
	if len(sources) == 0 {
		return nil, nil
	}
	pools := make(map[pool][]string)
	// Available capacity on receivers can only shrink. An upper bound in
	// each dimension can reject a source before scanning its entire pool.
	ceiling := make(map[pool]framework.Resources)
	indexed := make(map[string]bool)
	for ref, card := range cards {
		key := poolFor(s.Nodes[ref.node])
		free, cap := card.Free(), ceiling[key]
		ceiling[key] = framework.Resources{MilliGPU: max(cap.MilliGPU, free.MilliGPU), GPUMemory: max(cap.GPUMemory, free.GPUMemory)}
		if !indexed[ref.node] {
			pools[key] = append(pools[key], ref.node)
			indexed[ref.node] = true
		}
	}
	var trial *cache.Trial
	targets := make(map[cardRef]bool)
	var plan []api.PodMovement
	for _, src := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(plan) == limit {
			break
		}
		if targets[src] || len(groups[src]) > limit-len(plan) {
			continue
		}
		key := poolFor(s.Nodes[src.node])
		if !s.Requests[groups[src][0].UID].Device().Fits(ceiling[key]) {
			continue
		}
		if trial == nil {
			trial = s.NewTrial()
		}
		// Discard the entire trial if any member fails to fit. Previously
		// emptied cards are never targets, and receivers never become sources.
		batch, err := b.drain(ctx, trial, src, groups[src], pools[key])
		if err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			trial.Rollback()
			continue
		}
		for _, m := range batch {
			targets[cardRef{m.TargetNode, m.TargetCard}] = true
		}
		plan = append(plan, batch...)
		trial.Commit()
	}
	return plan, nil
}

// drain edits a private trial. Refitting every Pod incorporates earlier
// reservations, including Pod slots and CPU consumed on another node.
func (b *EGPUBinPacking) drain(ctx context.Context, trial *cache.Trial, src cardRef, pods []*v1.Pod, names []string) ([]api.PodMovement, error) {
	var batch []api.PodMovement
	for _, p := range pods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		placed := false
		for _, dst := range destinations(trial.ReschedulingSnapshot, src, names, trial.Requests[p.UID].Device()) {
			fit, err := b.Handle.FindNodesThatFitPod(trial.ReschedulingSnapshot, p, []string{dst.node})
			if err != nil {
				return nil, err
			}
			if len(fit) == 0 {
				continue
			}
			if err := trial.Move(p, dst.node, dst.id); err != nil {
				return nil, err
			}
			batch = append(batch, api.PodMovement{
				Pod: p, PreviousNode: src.node, PreviousCard: src.id, TargetNode: dst.node, TargetCard: dst.id,
			})
			placed = true
			break
		}
		if !placed {
			return nil, nil
		}
	}
	return batch, nil
}
