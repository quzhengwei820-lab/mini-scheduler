package policycontroller

import (
	"context"
	"fmt"
	"maps"
	"reflect"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel/pkg/metrics"
	podutil "mini-scheduler/godel/pkg/util/pod"

	"k8s.io/apimachinery/pkg/types"
)

// RunRound keeps the original single-proposal API. For a full drain use RunBatch.
func (pc *PolicyController) RunRound(ctx context.Context) (*api.PodMovement, error) {
	moves, err := pc.RunBatch(ctx)
	if err != nil || len(moves) == 0 {
		return nil, err
	}
	return &moves[0], nil
}

// RunBatch never applies a partial simulation. Refit the complete plan before
// making any API write. Evictions themselves are individual API operations.
func (pc *PolicyController) RunBatch(ctx context.Context) ([]api.PodMovement, error) {
	defer metrics.Track("reschedule")()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	before := pc.cache.UpdateSnapshot()
	stop := metrics.Track("detect")
	detected, err := pc.policy.Detector.Detect(ctx, before)
	stop()
	if err != nil || len(detected.Pods) == 0 {
		return nil, err
	}
	stop = metrics.Track("plan")
	moves, err := pc.policy.Algorithm.Reschedule(ctx, before, detected)
	stop()
	if err != nil || len(moves) == 0 {
		return nil, err
	}
	if len(moves) > pc.policy.MaxMovements {
		return nil, fmt.Errorf("movement budget exceeded")
	}
	if err := pc.checkMovementItems(before, moves); err != nil {
		return nil, err
	}
	if err := pc.makeMovements(ctx, moves); err != nil {
		return nil, err
	}
	return moves, nil
}

func (pc *PolicyController) checkMovementItems(before *cache.ReschedulingSnapshot, moves []api.PodMovement) error {
	defer metrics.Track("refit")()
	now := pc.cache.UpdateSnapshot()
	// A third node can change the Gang gain of a domain without changing
	// either endpoint. Recheck the domain baseline as well as the endpoints.
	checkNode := func(name string) error {
		a, b := before.Nodes[name], now.Nodes[name]
		old, wasReady := before.Infos[name]
		current, ready := now.Infos[name]
		if a == nil || b == nil || a.UID != b.UID || !ready || !wasReady || !old.Node.Equal(current.Node) ||
			!maps.Equal(a.Labels, b.Labels) || !reflect.DeepEqual(a.Spec.Taints, b.Spec.Taints) {
			return fmt.Errorf("node %s changed during planning", name)
		}
		return nil
	}
	if pc.policy.Algorithm.Name() == "TopologyBinPacking" {
		if len(now.Infos) != len(before.Infos) {
			return fmt.Errorf("topology changed during planning")
		}
		for name := range before.Infos {
			if err := checkNode(name); err != nil {
				return err
			}
		}
	}
	for _, m := range moves {
		if err := checkNode(m.PreviousNode); err != nil {
			return err
		}
		if err := checkNode(m.TargetNode); err != nil {
			return err
		}
	}
	seen := map[types.UID]bool{}
	for i := range moves {
		m := &moves[i]
		if m.Pod == nil || seen[m.Pod.UID] {
			return fmt.Errorf("missing or repeated pod in movement plan")
		}
		seen[m.Pod.UID] = true
		p := now.Pods[types.NamespacedName{Namespace: m.Pod.Namespace, Name: m.Pod.Name}]
		if p == nil || p.UID != m.Pod.UID || p.ResourceVersion != m.Pod.ResourceVersion ||
			p.Spec.NodeName != m.PreviousNode || !pc.handle.CheckMovementItem(p) {
			return fmt.Errorf("pod changed or no longer eligible")
		}
		if now.Requests[p.UID].IsEGPU() && (m.PreviousCard == "" || m.PreviousCard != p.Annotations[podutil.EGPUCardAnnotation]) {
			return fmt.Errorf("source card changed for %s", p.Name)
		}
		fit, err := pc.handle.FindNodesThatFitPod(now, p, []string{m.TargetNode})
		if err != nil {
			return err
		}
		if len(fit) == 0 {
			return fmt.Errorf("pod no longer fits %s", m.TargetNode)
		}
		if err := now.AssumeCard(p, m.TargetNode, m.TargetCard); err != nil {
			return err
		}
		m.SourceAfter = now.Infos[m.PreviousNode].Used
		m.TargetAfter = now.Infos[m.TargetNode].Used
		m.Pod = p.DeepCopy()
	}
	return nil
}
