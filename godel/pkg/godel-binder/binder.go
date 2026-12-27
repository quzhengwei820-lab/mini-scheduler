// Package binder rechecks assumed units and commits their Pod bindings.
package binder

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-binder/framework"
	"mini-scheduler/godel/pkg/godel-binder/framework/plugins/defaultbinder"
	"mini-scheduler/godel/pkg/metrics"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

type Binder struct {
	occupancy    occupancy
	workers      int
	pool         *bindingPool
	comm         communicator.Communicator
	name         string
	gpu          v1.ResourceName
	framework    *framework.Framework
	attempts     map[types.UID]bindingAttempt
	waitingSince map[string]time.Time
}

// Pending, successful and uncertain writes can all precede the informer update.
type bindingAttempt struct {
	pending   *bindingCall
	version   string
	nodeUID   types.UID
	card      string
	node      string
	confirmed bool
	failures  int
	retryAt   time.Time
}

func New(comm communicator.Communicator, schedulerName string, gpu v1.ResourceName, plugins ...api.Plugin) *Binder {
	configured := append([]api.Plugin{defaultbinder.BindingPreconditions{}, defaultbinder.BindingLog{}}, plugins...)
	return &Binder{
		comm:         comm,
		name:         schedulerName,
		gpu:          gpu,
		framework:    framework.New(defaultbinder.DefaultBinder{Communicator: comm}, configured...),
		attempts:     make(map[types.UID]bindingAttempt),
		waitingSince: make(map[string]time.Time),
	}
}

func (b *Binder) BindPhase(ctx context.Context, pod *v1.Pod, node string) error {
	defer metrics.Track("bind")()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.framework.Run(ctx, pod, node); err != nil {
		slog.Warn("binding failed", "pod", pod.Namespace+"/"+pod.Name, "node", node, "err", err)
		return err
	}
	return nil
}

func outcomeUnknown(err error) bool {
	return !errors.Is(err, framework.ErrPreBind) && communicator.OutcomeUnknown(err)
}
