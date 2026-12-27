package gpubinpacking

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
)

const TopologyBinPackingName = "TopologyBinPacking"

type TopologyBinPacking struct {
	Handle                  api.ReschedulerFrameworkHandle
	MaxMovements            int
	TopologyKey             string
	GangCards, GangPodCards int64
}

func (*TopologyBinPacking) Name() string { return TopologyBinPackingName }

type pool struct{ level, accelerator string }
type domainKey struct {
	pool
	name string
}

type domain struct {
	key                    domainKey
	used, movable, minimum int64
	pods                   []*v1.Pod
}

// This miniature assumes an ordinary future Gang with no tolerations. Exclude
// unavailable capacity and mixed eGPU devices from its whole-card accounting.
func (p *TopologyBinPacking) key(s *cache.ReschedulingSnapshot, name string) (domainKey, bool) {
	node := s.Nodes[name]
	info, ok := s.Infos[name]
	capacity := info.Node.Capacity
	if !ok || node == nil || capacity.GPU <= 0 || capacity.IsEGPU() || !podutil.ToleratesNode(&v1.Pod{}, node) {
		return domainKey{}, false
	}
	label := name
	if p.TopologyKey != "" {
		label = node.Labels[p.TopologyKey]
	}
	return domainKey{pool{node.Labels["nodeLevel"], node.Labels["accelerator"]}, label}, label != ""
}

func (p *TopologyBinPacking) Detect(ctx context.Context, s *cache.ReschedulingSnapshot) (api.DetectorResult, error) {
	var out api.DetectorResult
	for _, pod := range s.Pods {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if s.Requests[pod.UID].GPU <= 0 {
			continue
		}
		if _, ok := p.key(s, pod.Spec.NodeName); ok && p.Handle.CheckMovementItem(pod) {
			out.Pods = append(out.Pods, pod)
		}
	}
	// Concentrate moves on lightly occupied nodes first. Larger requests
	// have fewer possible destinations and get first choice within a node.
	slices.SortFunc(out.Pods, func(a, b *v1.Pod) int {
		an, bn := a.Spec.NodeName, b.Spec.NodeName
		return cmp.Or(cmp.Compare(s.Infos[an].Used.GPU, s.Infos[bn].Used.GPU), cmp.Compare(an, bn),
			cmp.Compare(s.Requests[b.UID].GPU, s.Requests[a.UID].GPU),
			cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	return out, nil
}

// Reschedule tries one source at a time against an isolated copy of the
// observed allocations. Only one verified batch is returned per round.
func (p *TopologyBinPacking) Reschedule(ctx context.Context, s *cache.ReschedulingSnapshot, d api.DetectorResult) ([]api.PodMovement, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.MaxMovements < 0 || p.GangCards < 0 || p.GangPodCards < 0 || p.GangCards%max(p.GangPodCards, 1) != 0 {
		return nil, fmt.Errorf("invalid movement limit or Gang shape")
	}
	domains := map[domainKey]*domain{}
	keys := map[string]domainKey{}
	// Build the sorted receiver pools and per-domain baseline once. The
	// simulation still checks remaining capacity after each accepted Pod.
	receivers := make(map[pool][]string)
	maxFree := make(map[pool]int64)
	available := make(map[domainKey]int64)
	for name, info := range s.Infos {
		key, ok := p.key(s, name)
		if !ok {
			continue
		}
		keys[name] = key
		if domains[key] == nil {
			domains[key] = &domain{key: key}
		}
		domains[key].used += info.Used.GPU
		free := info.Free().GPU
		if free > 0 {
			receivers[key.pool] = append(receivers[key.pool], name)
			maxFree[key.pool] = max(maxFree[key.pool], free)
		}
		if p.GangCards > 0 {
			available[key] += p.usable(free)
		}
	}
	for _, names := range receivers {
		slices.Sort(names)
	}
	for _, pod := range d.Pods {
		source := domains[keys[pod.Spec.NodeName]]
		if source == nil || s.Requests[pod.UID].GPU <= 0 || !p.Handle.CheckMovementItem(pod) {
			continue
		}
		source.pods = append(source.pods, pod)
		need := s.Requests[pod.UID].GPU
		source.movable += need
		if source.minimum == 0 || need < source.minimum {
			source.minimum = need
		}
	}
	sources := slices.Collect(maps.Values(domains))
	slices.SortFunc(sources, func(a, b *domain) int {
		return cmp.Or(cmp.Compare(a.used, b.used), cmp.Compare(a.key.level, b.key.level),
			cmp.Compare(a.key.accelerator, b.key.accelerator), cmp.Compare(a.key.name, b.key.name))
	})
	var trial *cache.Trial
	var targets []string
	var best []api.PodMovement
	var gain int64
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if source.movable == 0 || source.minimum > maxFree[source.key.pool] {
			continue
		}
		if p.GangCards == 0 && (source.movable != source.used || len(source.pods) > max(1, p.MaxMovements)) {
			continue // Protected GPU loads or the movement budget prevent a complete drain.
		}
		targets = targets[:0]
		for _, name := range receivers[source.key.pool] {
			key := keys[name]
			if s.Infos[name].Free().GPU < source.minimum {
				continue
			}
			if p.GangCards == 0 && (key == source.key || domains[key].used == 0) {
				continue
			}
			targets = append(targets, name)
		}
		if len(targets) == 0 {
			continue
		}
		if trial == nil {
			trial = s.NewTrial()
		}
		moves, delta, err := p.simulate(ctx, trial, source, keys, targets, maps.Clone(available))
		trial.Rollback()
		if err != nil {
			return nil, err
		}
		if p.GangCards == 0 && len(moves) > 0 {
			return moves, nil
		}
		if delta > gain || (delta == gain && delta > 0 && len(moves) < len(best)) {
			gain, best = delta, moves
		}
	}
	return best, nil
}
