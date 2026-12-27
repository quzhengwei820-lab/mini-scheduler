package gpubinpacking

import (
	"context"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
)

// Round on each node before adding up a domain. A Pod requesting four GPUs
// cannot use two cards from each of two machines.
func (p *TopologyBinPacking) usable(free int64) int64 {
	size := max(1, p.GangPodCards)
	return max(0, free) / size * size
}

type receiver struct {
	name             string
	gain, free, drop int64
	ownDomain        bool
}

// Prefer consuming other domains' remainders to retaining work inside the
// source. A useful same-domain consolidation is still possible when card
// quantization prevents a group from fitting on the current nodes.
func (r receiver) better(best receiver) bool {
	switch {
	case best.name == "":
		return true
	case r.gain != best.gain:
		return r.gain > best.gain
	case r.ownDomain != best.ownDomain:
		return !r.ownDomain
	case r.drop != best.drop:
		return r.drop < best.drop
	case r.free != best.free:
		return r.free < best.free
	default:
		return r.name < best.name
	}
}

func (p *TopologyBinPacking) simulate(ctx context.Context, trial *cache.Trial, source *domain, keys map[string]domainKey, targets []string, available map[domainKey]int64) ([]api.PodMovement, int64, error) {
	s := trial.ReschedulingSnapshot
	var moves []api.PodMovement
	var gain, bestGain int64
	bestEnd := 0
	sources, receivers := map[string]bool{}, map[string]bool{}
	for _, pod := range source.pods {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if len(moves) >= max(p.MaxMovements, 1) {
			break
		}
		from := pod.Spec.NodeName
		// No node acts as both a source and a receiver in a batch.
		if receivers[from] {
			continue
		}
		fit, err := p.Handle.FindNodesThatFitPod(s, pod, targets)
		if err != nil {
			return nil, 0, err
		}
		need := s.Requests[pod.UID].GPU
		free := s.Infos[from].Free().GPU
		add := p.usable(free+need) - p.usable(free)
		var best receiver
		for _, name := range fit {
			if name == from || sources[name] {
				continue
			}
			key := keys[name]
			left := s.Infos[name].Free().GPU
			drop := p.usable(left) - p.usable(left-need)
			var delta int64
			if size := p.GangCards; size > 0 {
				src, dst := available[source.key], available[key]
				if key == source.key {
					delta = (src+add-drop)/size - src/size
				} else {
					delta = (src+add)/size - src/size + (dst-drop)/size - dst/size
				}
			}
			candidate := receiver{name: name, gain: delta, free: left, drop: drop, ownDomain: key == source.key}
			if candidate.better(best) {
				best = candidate
			}
		}
		if best.name == "" {
			if p.GangCards == 0 {
				return nil, 0, nil
			}
			continue
		}
		if err := trial.Move(pod, best.name, ""); err != nil {
			return nil, 0, err
		}
		move := api.PodMovement{Pod: pod, PreviousNode: from, TargetNode: best.name}
		if p.TopologyKey != "" {
			move.PreviousDomain, move.TargetDomain = source.key.name, keys[best.name].name
			move.GangSlotDelta = best.gain
		}
		moves = append(moves, move)
		sources[from], receivers[best.name] = true, true
		if p.GangCards > 0 {
			available[source.key] += add
			available[keys[best.name]] -= best.drop
		}
		gain += best.gain
		if gain > bestGain {
			bestGain, bestEnd = gain, len(moves)
		}
	}
	if p.GangCards == 0 {
		return moves, 0, nil
	}
	// Keep the shortest verified prefix with the largest net gain. Zero gain
	// includes plans that merely transfer a schedulable group between domains.
	if bestEnd == 0 {
		return nil, 0, nil
	}
	return moves[:bestEnd], bestGain, nil
}
