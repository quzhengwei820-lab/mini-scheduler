package gpushapepacking

import (
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
)

func TestGPUShapePacking(t *testing.T) {
	for _, tc := range []struct{ capacity, free, request, want int64 }{
		{8, 8, 1, 0}, {8, 1, 1, 100}, {8, 5, 1, 83}, {8, 4, 1, 16},
		{8, 8, 8, 50}, {16, 12, 4, 62}, {15, 8, 8, 62}, {1, 1, 1, 50},
		{8, 4, 0, 0}, {8, 2, 4, 0}, {0, 0, 1, 0},
	} {
		n := api.Node{Capacity: api.Resources{GPU: tc.capacity}}
		p := api.Pod{Requests: api.Resources{GPU: tc.request}}
		if got := (GPUShapePacking{}).Score(p, n, api.Resources{GPU: tc.capacity - tc.free}); got != tc.want {
			t.Errorf("capacity=%d free=%d request=%d: score %d, want %d", tc.capacity, tc.free, tc.request, got, tc.want)
		}
	}
}
