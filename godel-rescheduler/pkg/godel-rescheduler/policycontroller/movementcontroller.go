package policycontroller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel/pkg/metrics"
	podutil "mini-scheduler/godel/pkg/util/pod"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Target nodes and cards are simulation results. The ReplicaSet creates the
// replacement and the scheduler must check current availability again.
func (pc *PolicyController) makeMovements(ctx context.Context, moves []api.PodMovement) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, m := range moves {
		fields := []any{"policy", pc.policy.Algorithm.Name(), "pod", m.Pod.Namespace + "/" + m.Pod.Name,
			"from", m.PreviousNode, "suggestedTarget", m.TargetNode,
			"sourceAfterMilliCPU", m.SourceAfter.MilliCPU, "targetAfterMilliCPU", m.TargetAfter.MilliCPU}
		if m.TargetDomain != "" {
			fields = append(fields, "fromDomain", m.PreviousDomain, "targetDomain", m.TargetDomain)
			if m.GangSlotDelta != 0 {
				fields = append(fields, "gangSlotDelta", m.GangSlotDelta)
			}
		}
		if m.TargetCard != "" {
			fields = append(fields, "fromCard", m.PreviousCard, "targetCard", m.TargetCard,
				"sourceAfterMilliGPU", m.SourceAfter.MilliGPU, "targetAfterMilliGPU", m.TargetAfter.MilliGPU,
				"sourceAfterGPUMemory", m.SourceAfter.GPUMemory, "targetAfterGPUMemory", m.TargetAfter.GPUMemory)
		} else if m.TargetAfter.GPU > 0 {
			fields = append(fields, "sourceAfterGPU", m.SourceAfter.GPU, "targetAfterGPU", m.TargetAfter.GPU)
		}
		slog.Info("planned movement", append(fields, "dryRun", pc.dryRun)...)
	}
	if pc.dryRun {
		return nil
	}
	workers := pc.policy.EvictionWorkers
	if workers < 1 || workers > 128 {
		return fmt.Errorf("eviction-workers must be between 1 and 128")
	}
	if err := pc.preflight(ctx, moves, workers); err != nil {
		return err
	}
	return pc.evict(ctx, moves, workers)
}

// runBatch waits for every in-flight request. Each worker owns one error slot
// so the caller can report results in plan order even if replies are reversed.
func runBatch(ctx context.Context, size int, call func(int) error) []error {
	errs := make([]error, size)
	run := func(i int) {
		if err := ctx.Err(); err != nil {
			errs[i] = err
			return
		}
		errs[i] = call(i)
	}
	var wg sync.WaitGroup
	for i := 1; i < size; i++ {
		wg.Go(func() { run(i) })
	}
	run(0)
	wg.Wait()
	return errs
}

type ownerCheck struct {
	types.NamespacedName
	uid   types.UID
	moves int
}

// Preflight all distinct controllers before the first eviction. Count the
// entire plan, including moves assigned to later batches, against each owner.
func (pc *PolicyController) preflight(ctx context.Context, moves []api.PodMovement, workers int) error {
	byUID := make(map[types.UID]*ownerCheck)
	var owners []*ownerCheck
	for _, m := range moves {
		owner := metav1.GetControllerOfNoCopy(m.Pod)
		if owner == nil || owner.APIVersion != "apps/v1" || owner.Kind != "ReplicaSet" || owner.Name == "" || owner.UID == "" {
			return fmt.Errorf("missing ReplicaSet owner")
		}
		key := types.NamespacedName{Namespace: m.Pod.Namespace, Name: owner.Name}
		check := byUID[owner.UID]
		if check == nil {
			check = &ownerCheck{NamespacedName: key, uid: owner.UID}
			byUID[owner.UID] = check
			owners = append(owners, check)
		} else if check.NamespacedName != key {
			return fmt.Errorf("inconsistent ReplicaSet identity for %s", key)
		}
		check.moves++
	}
	for batch := range slices.Chunk(owners, workers) {
		if err := ctx.Err(); err != nil {
			return err
		}
		errs := runBatch(ctx, len(batch), func(i int) error {
			defer metrics.Track("replicaset_check")()
			check := batch[i]
			checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			rs, err := pc.client.AppsV1().ReplicaSets(check.Namespace).Get(checkCtx, check.Name, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("check ReplicaSet %s: %w", check.NamespacedName, err)
			}
			if rs.UID != check.uid || rs.DeletionTimestamp != nil || int(rs.Status.AvailableReplicas) <= check.moves {
				return fmt.Errorf("ReplicaSet %s changed or has insufficient available replicas for %d moves", check.NamespacedName, check.moves)
			}
			return nil
		})
		if err := errors.Join(errs...); err != nil {
			return err
		}
	}
	return nil
}

func (pc *PolicyController) evict(ctx context.Context, moves []api.PodMovement, workers int) error {
	accepted := 0
	seen := make(map[types.UID]bool)
	for len(moves) > 0 {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("stopped after %d accepted evictions: %w", accepted, err)
		}
		// Take a contiguous prefix. Stop at the next repeated owner so no
		// later request can jump ahead of a failed batch.
		clear(seen)
		for _, m := range moves[:min(workers, len(moves))] {
			uid := metav1.GetControllerOfNoCopy(m.Pod).UID
			if seen[uid] {
				break
			}
			seen[uid] = true
		}
		batch := moves[:len(seen)]
		errs := runBatch(ctx, len(batch), func(i int) error {
			defer metrics.Track("evict")()
			return podutil.Evict(ctx, pc.client.CoreV1(), batch[i].Pod)
		})
		for i, err := range errs {
			p := batch[i].Pod
			if err != nil {
				errs[i] = fmt.Errorf("evict %s/%s: %w", p.Namespace, p.Name, err)
				continue
			}
			accepted++
			slog.Info("eviction accepted", "pod", p.Namespace+"/"+p.Name)
		}
		if err := errors.Join(errs...); err != nil {
			return fmt.Errorf("stopped after %d accepted evictions: %w", accepted, err)
		}
		moves = moves[len(batch):]
	}
	return nil
}
