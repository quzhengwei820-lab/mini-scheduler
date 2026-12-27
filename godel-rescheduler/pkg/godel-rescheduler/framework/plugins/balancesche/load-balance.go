// Package balancesche implements the mini LoadBalance detector and algorithm.
package balancesche

import (
	"context"
	"maps"
	"slices"
	"strings"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"

	v1 "k8s.io/api/core/v1"
)

const Name = "LoadBalance"

type LoadBalance struct {
	Handle    api.ReschedulerFrameworkHandle
	Threshold int
}

func (*LoadBalance) Name() string { return Name }

func (b *LoadBalance) Detect(ctx context.Context, s *cache.ReschedulingSnapshot) (api.DetectorResult, error) {
	var result api.DetectorResult
	for _, p := range s.Pods {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		n := s.Infos[p.Spec.NodeName]
		cpu := n.Node.Capacity.MilliCPU
		req := s.Requests[p.UID]
		if !req.IsEGPU() && cpu > 0 && n.Used.MilliCPU*100 >= int64(b.Threshold)*cpu && req.MilliCPU > 0 && b.Handle.CheckMovementItem(p) {
			result.Pods = append(result.Pods, p)
		}
	}
	slices.SortFunc(result.Pods, func(a, b *v1.Pod) int { return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name) })
	return result, nil
}

// Propose at most one move. Minimize the larger of the two CPU request ratios,
// comparing improvements so moving a tiny Pod cannot hide a worse imbalance.
func (b *LoadBalance) Reschedule(ctx context.Context, s *cache.ReschedulingSnapshot, result api.DetectorResult) ([]api.PodMovement, error) {
	names := slices.Sorted(maps.Keys(s.Infos))
	// A target already at threshold can never accept a positive CPU request.
	names = slices.DeleteFunc(names, func(name string) bool {
		n := s.Infos[name]
		return n.Node.Capacity.MilliCPU <= 0 || n.Used.MilliCPU*100 >= int64(b.Threshold)*n.Node.Capacity.MilliCPU
	})
	candidates := make([]string, 0, len(names))
	var best *api.PodMovement
	var bestReduction float64
	for _, p := range result.Pods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		from := s.Infos[p.Spec.NodeName]
		req := s.Requests[p.UID]
		cpu := req.MilliCPU
		before := float64(from.Used.MilliCPU) / float64(from.Node.Capacity.MilliCPU)
		after := float64(from.Used.MilliCPU-cpu) / float64(from.Node.Capacity.MilliCPU)
		// The larger ratio is at least the source's post-move load.
		// Detection is in tie-break order, so an equal gain cannot win.
		if before-after <= bestReduction {
			continue
		}
		candidates = candidates[:0]
		for _, name := range names {
			to := s.Infos[name]
			if !req.Fits(to.Free()) {
				continue
			}
			target := float64(to.Used.MilliCPU+cpu) / float64(to.Node.Capacity.MilliCPU)
			if target < float64(b.Threshold)/100 && before-target > bestReduction {
				candidates = append(candidates, name)
			}
		}
		if len(candidates) == 0 {
			continue
		}
		fit, err := b.Handle.FindNodesThatFitPod(s, p, candidates)
		if err != nil {
			return nil, err
		}
		for _, name := range fit {
			to := s.Infos[name]
			target := float64(to.Used.MilliCPU+cpu) / float64(to.Node.Capacity.MilliCPU)
			if reduction := before - max(after, target); reduction > bestReduction {
				bestReduction = reduction
				best = &api.PodMovement{Pod: p, PreviousNode: p.Spec.NodeName, TargetNode: name}
			}
		}
	}
	if best == nil {
		return nil, nil
	}
	return []api.PodMovement{*best}, nil
}
