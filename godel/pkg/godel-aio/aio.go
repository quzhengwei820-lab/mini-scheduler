// Package aio runs the three stages with a shared in-memory Communicator.
package aio

import (
	"context"
	"errors"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-binder"
	"mini-scheduler/godel/pkg/godel-dispatcher"
	"mini-scheduler/godel/pkg/godel-scheduler"
	"mini-scheduler/godel/pkg/godel-scheduler/apis/config"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

type AIO struct {
	workers    int
	comm       communicator.Communicator
	dispatcher *dispatcher.Dispatcher
	scheduler  *scheduler.Scheduler
	binder     *binder.Binder
}

func New(client coreclient.PodsGetter, name string, gpu v1.ResourceName, preemption bool, plugins ...api.Plugin) *AIO {
	c := config.Default()
	c.SchedulerName, c.GPUResource, c.EnablePreemption = name, gpu, preemption
	return NewWithConfig(client, c, plugins...)
}

func NewWithConfig(client coreclient.PodsGetter, c config.GodelSchedulerConfiguration, plugins ...api.Plugin) *AIO {
	name, gpu := c.SchedulerName, c.GPUResource
	comm := communicator.NewInMemoryCommunicator(client)
	return &AIO{
		workers:    c.BindWorkers,
		comm:       comm,
		dispatcher: dispatcher.New(comm, name),
		scheduler:  scheduler.NewWithConfig(comm, c, plugins...),
		binder:     binder.New(comm, name, gpu),
	}
}

func (a *AIO) Run(ctx context.Context, factory informers.SharedInformerFactory) error {
	wake := make(chan struct{}, 1)
	stop := a.binder.Start(ctx, a.workers, func() { common.Signal(wake) })
	defer stop()
	return common.RunWithWake(ctx, factory, a.Reconcile, a.scheduler.Due, wake)
}

// Reconcile uses an immutable informer snapshot throughout the pass. Each
// component reads the previous stage's handoff, never its private data.
func (a *AIO) Reconcile(ctx context.Context, view common.Snapshot) (bool, error) {
	dispatchErr := a.dispatcher.Dispatch(ctx, a.comm.Observe(view.Pods))
	retry, scheduleErr := a.scheduler.Reconcile(ctx, view)
	bindRetry, bindErr := a.binder.CheckAndBindUnits(ctx, a.comm.Observe(view.Pods), view.Nodes, view.Now)
	return retry || bindRetry, errors.Join(dispatchErr, scheduleErr, bindErr)
}
