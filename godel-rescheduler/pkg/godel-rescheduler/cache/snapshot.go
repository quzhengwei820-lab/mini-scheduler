package cache

import (
	"fmt"
	"maps"

	framework "mini-scheduler/godel/pkg/framework/api"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// A snapshot owns its allocation counters, never mutating informer objects.
type ReschedulingSnapshot struct {
	Nodes    map[string]*v1.Node
	Pods     map[types.NamespacedName]*v1.Pod
	Infos    map[string]framework.NodeInfo
	Requests map[types.UID]framework.Resources
}

// Clone shares immutable informer objects and card inventories. Movements
// replace entries, so a failed batch can be discarded without a rollback.
func (s *ReschedulingSnapshot) Clone() *ReschedulingSnapshot {
	return &ReschedulingSnapshot{Nodes: s.Nodes, Pods: maps.Clone(s.Pods), Infos: maps.Clone(s.Infos), Requests: s.Requests}
}

func (s *ReschedulingSnapshot) AssumePod(p *v1.Pod, target string) error {
	return s.AssumeCard(p, target, "")
}

// AssumeCard reserves both the target node and a specific device, atomically.
// Moving across cards within a node leaves its aggregate usage unchanged.
func (s *ReschedulingSnapshot) AssumeCard(p *v1.Pod, target, card string) error {
	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	current := s.Pods[key]
	source := p.Spec.NodeName
	from, sourceOK := s.Infos[source]
	to, targetOK := s.Infos[target]
	r, known := s.Requests[p.UID]
	if current == nil || current.UID != p.UID || current.Spec.NodeName != source || !sourceOK || !targetOK || !known || !r.Fits(from.Used) ||
		(source == target && (card == "" || card == current.Annotations[podutil.EGPUCardAnnotation])) {
		return fmt.Errorf("invalid movement for %s", key)
	}
	from.Used = from.Used.Sub(r)
	if r.IsEGPU() {
		var ok bool
		from.Node.Cards, ok = from.Node.Cards.WithUsage(current.Annotations[podutil.EGPUCardAnnotation], framework.Resources{}.Sub(r))
		if !ok {
			return fmt.Errorf("cannot release source card for %s", key)
		}
	}
	if source == target {
		to = from
	}
	if !r.Fits(to.Free()) || r.IsEGPU() != (card != "") {
		return fmt.Errorf("cannot assume %s on %s", key, target)
	}
	copy := current.DeepCopy()
	if card != "" {
		var ok bool
		to.Node.Cards, ok = to.Node.Cards.WithUsage(card, r)
		if !ok {
			return fmt.Errorf("cannot assume %s on %s/%s", key, target, card)
		}
		copy.Annotations[podutil.EGPUCardAnnotation] = card
	}
	to.Used = to.Used.Add(r)
	s.Infos[source] = from
	s.Infos[target] = to
	copy.Spec.NodeName = target
	s.Pods[key] = copy
	return nil
}
