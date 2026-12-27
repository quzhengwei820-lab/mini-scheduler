package unitscheduler

import (
	"context"
	"errors"
	"fmt"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	"mini-scheduler/godel/pkg/metrics"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
)

// UnitInfo holds the same member and node view for planning and preemption.
type UnitInfo struct {
	*queue.Unit
	Gang  api.Gang
	Nodes map[string]*v1.Node
}

func NewUnitInfo(unit *queue.Unit, nodes map[string]*v1.Node) *UnitInfo {
	gang := api.Gang{ID: unit.Key, MinMember: unit.MinMember, Tree: unit.Tree, Pods: make([]api.Pod, 0, len(unit.Pending))}
	for id, member := range unit.Pending {
		gang.Pods = append(gang.Pods, api.Pod{ID: id, Requests: member.Requests})
	}
	return &UnitInfo{Unit: unit, Gang: gang, Nodes: nodes}
}

func (u *UnitInfo) Eligible(p api.Pod, n api.Node) bool {
	member, node := u.Pending[p.ID], u.Nodes[n.Name]
	if node == nil || member.Pod == nil {
		return false
	}
	matched, err := member.Affinity.Match(node)
	return err == nil && matched && podutil.ToleratesNode(member.Pod, node)
}

// Schedule consumes one ready unit. Only a complete minimum-sized plan may
// leave the search. Actual Binding is the responsibility of the Binder.
func (s *Scheduler) Schedule(ctx context.Context, u *UnitInfo, comm communicator.Communicator) (api.Result, error) {
	defer metrics.Track("schedule_unit")()
	result, err := s.Plan(u.Gang, u.Bound, u.Eligible)
	if err != nil || result.Status != api.Scheduled {
		return result, err
	}
	errs := communicator.Handoffs(ctx, comm, len(result.Placements), func(i int) error {
		placement := result.Placements[i]
		member := u.Pending[placement.Pod]
		pending := member.Pod
		if placement.Card != "" {
			pending = pending.DeepCopy()
			if pending.Annotations == nil {
				pending.Annotations = map[string]string{}
			}
			pending.Annotations[podutil.EGPUCardAnnotation] = placement.Card
		}
		if err := comm.AssumePod(ctx, pending, u.Nodes[placement.Node]); err != nil {
			return fmt.Errorf("assume %s on %s: %w", member.Pod.Name, placement.Node, err)
		}
		return nil
	})
	// Account every successful patch before another unit can be planned,
	// including successes after a sibling failed.
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, placement := range result.Placements {
		if errs[i] == nil {
			errs[i] = s.cache.AssumePod(placement.Node, placement.Card, u.Pending[placement.Pod].Requests)
		}
	}
	return result, errors.Join(errs...)
}
