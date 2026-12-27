// Package gpushapepacking favors free GPU counts divisible by large powers of two.
package gpushapepacking

import (
	"math/bits"

	"mini-scheduler/godel/pkg/framework/api"
)

type GPUShapePacking struct{}

func (GPUShapePacking) Name() string                                 { return "GPUShapePacking" }
func (GPUShapePacking) ConcurrentNodes() bool                        { return true }
func (GPUShapePacking) NeedsScore(pod api.Pod, hasDomains bool) bool { return pod.Requests.GPU > 0 }

// Score compares fragmentation before and after this allocation. An empty
// or full node scores above every partial shape. For a partially used node,
// the number of trailing zero bits gives the largest power-of-two request
// that can use all remaining cards without a remainder.
func (GPUShapePacking) Score(p api.Pod, n api.Node, used api.Resources) int64 {
	capacity, request := n.Capacity.GPU, p.Requests.GPU
	free := capacity - used.GPU
	if capacity <= 0 || used.GPU < 0 || request <= 0 || request > free {
		return 0
	}
	if capacity == 1 {
		return 50
	}
	best := int64(bits.Len64(uint64(capacity - 1)))
	shape := func(cards int64) int64 {
		if cards == 0 || cards == capacity {
			return best
		}
		return int64(bits.TrailingZeros64(uint64(cards)))
	}
	delta := shape(free-request) - shape(free)
	return (best + delta) * 100 / (2 * best)
}
