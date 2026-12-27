// Package gpubinpacking consolidates whole GPU requests at node or network-domain scope.
package gpubinpacking

import (
	"context"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
)

const Name = "GPUBinPacking"

type GPUBinPacking struct {
	Handle       api.ReschedulerFrameworkHandle
	MaxMovements int
}

func (*GPUBinPacking) Name() string { return Name }

// A node is a single-node domain. The whole-domain planner consequently
// only moves into occupied nodes, leaving completely free GPUs intact.
func (p *GPUBinPacking) nodePlanner() *TopologyBinPacking {
	return &TopologyBinPacking{Handle: p.Handle, MaxMovements: p.MaxMovements}
}

func (p *GPUBinPacking) Detect(ctx context.Context, s *cache.ReschedulingSnapshot) (api.DetectorResult, error) {
	return p.nodePlanner().Detect(ctx, s)
}

func (p *GPUBinPacking) Reschedule(ctx context.Context, s *cache.ReschedulingSnapshot, d api.DetectorResult) ([]api.PodMovement, error) {
	return p.nodePlanner().Reschedule(ctx, s, d)
}
