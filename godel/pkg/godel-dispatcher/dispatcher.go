// Package dispatcher assigns pending Pods to the single mini scheduler.
package dispatcher

import (
	"context"
	"errors"
	"fmt"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/metrics"

	v1 "k8s.io/api/core/v1"
)

type Dispatcher struct {
	comm communicator.Communicator
	name string
}

func New(comm communicator.Communicator, schedulerName string) *Dispatcher {
	return &Dispatcher{comm: comm, name: schedulerName}
}

// Dispatch skips Pods already handed off. A failed write for one Pod should
// not prevent independent Pods from reaching the scheduling queue.
func (d *Dispatcher) Dispatch(ctx context.Context, pods []*v1.Pod) error {
	defer metrics.Track("dispatch")()
	var pending []*v1.Pod
	for _, pod := range pods {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !communicator.Pending(pod, d.name) {
			continue
		}
		pending = append(pending, pod)
	}
	if len(pending) == 0 {
		return nil
	}
	errs := communicator.Handoffs(ctx, d.comm, len(pending), func(i int) error {
		p := pending[i]
		if err := d.comm.DispatchPod(ctx, p, d.name); err != nil {
			return fmt.Errorf("dispatch %s/%s: %w", p.Namespace, p.Name, err)
		}
		return nil
	})
	return errors.Join(errs...)
}
