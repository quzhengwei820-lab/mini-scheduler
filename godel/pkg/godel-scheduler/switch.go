package scheduler

import (
	"context"
	"log/slog"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	unitscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/unit_scheduler"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

type ScheduleDataSet struct {
	queue    *queue.SchedulingQueue
	observed *podIndex
	engine   *unitscheduler.Scheduler
	nodes    map[string]api.Node
	comm     communicator.Communicator

	name             string
	gpu              v1.ResourceName
	topologyKey      string
	enablePreemption bool
	evictions        map[types.UID]eviction
}

// Run drains a snapshot of the Ready queue once. A failed unit must go
// through backoff before it can be selected again.
func (d *ScheduleDataSet) Run(ctx context.Context, view common.Snapshot) (bool, error) {
	ready, retry, err := d.updateCacheAndQueue(ctx, view)
	if err != nil {
		return true, err
	}
	for _, unit := range d.queue.Ready(view.Now) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		info := unitscheduler.NewUnitInfo(unit, ready)
		result, err := d.engine.Schedule(ctx, info, d.comm)
		if err != nil {
			slog.Warn("unit scheduling failed", "unit", unit.Key, "err", err)
			d.queue.Fail(unit.Key, view.Now, true)
			continue
		}
		if result.Status == api.Scheduled {
			if result.Remaining > 0 {
				d.queue.Fail(unit.Key, view.Now, false)
			} else {
				d.queue.Done(unit.Key)
			}
			continue
		}
		slog.Debug("unit pending", "unit", unit.Key, "reason", result.Reason)
		transient := false
		// A flat victim plan cannot establish the child thresholds of a tree.
		if d.enablePreemption && unit.Tree == nil && len(d.evictions) == 0 && result.Reason != "search budget exhausted" {
			transient, err = d.preempt(ctx, info, view.Pods)
			if err != nil {
				slog.Warn("preemption failed", "unit", unit.Key, "err", err)
				transient = true
			}
		}
		d.queue.Fail(unit.Key, view.Now, transient)
		if len(d.evictions) > 0 {
			return retry || transient, nil
		}
	}
	return retry, nil
}
