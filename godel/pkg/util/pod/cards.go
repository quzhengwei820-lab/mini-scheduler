package pod

import (
	"encoding/json"
	"maps"
	"slices"

	"mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
)

const (
	ResourceMilliGPU    v1.ResourceName = "resource.katalyst.kubewharf.io/milligpu"
	ResourceGPUMemory   v1.ResourceName = "resource.katalyst.kubewharf.io/gpu_memory"
	EGPUCardsAnnotation                 = "mini-scheduler.io/egpu-cards"
	EGPUCardAnnotation                  = "mini-scheduler.io/egpu-card"
)

// Cards reads the mini substitute for KCNR. Missing or inconsistent inventory
// disables eGPU placement without affecting ordinary CPU-only Pods.
func Cards(node *v1.Node) *api.CardSet {
	raw := node.Annotations[EGPUCardsAnnotation]
	if raw == "" {
		return nil
	}
	var inventory map[string]struct {
		MilliGPU  int64 `json:"milliGPU"`
		GPUMemory int64 `json:"gpuMemory"`
	}
	if err := json.Unmarshal([]byte(raw), &inventory); err != nil || len(inventory) == 0 {
		return nil
	}
	available := ResourceValues(node.Status.Allocatable, "").Device()
	var cards api.CardSet
	for _, id := range slices.Sorted(maps.Keys(inventory)) {
		spec := inventory[id]
		capacity := api.Resources{MilliGPU: spec.MilliGPU, GPUMemory: spec.GPUMemory}
		if id == "" || spec.MilliGPU <= 0 || spec.MilliGPU > 1000 || spec.GPUMemory <= 0 || !capacity.Fits(available) {
			return nil
		}
		available = available.Sub(capacity)
		cards = append(cards, api.Card{ID: id, Capacity: capacity})
	}
	return &cards
}

// AccountCard fails closed if the actual device of an active consumer is unknown.
// Whole GPU and eGPU pools are separate in the mini model.
func AccountCard(cards *api.CardSet, p *v1.Pod, r api.Resources) *api.CardSet {
	if r.GPU > 0 {
		return nil
	}
	if !r.IsEGPU() {
		return cards
	}
	if r.MilliGPU <= 0 || r.GPUMemory <= 0 {
		return nil
	}
	updated, _ := cards.WithUsage(p.Annotations[EGPUCardAnnotation], r)
	return updated
}
