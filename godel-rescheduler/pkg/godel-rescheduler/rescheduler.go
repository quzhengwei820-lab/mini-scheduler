// Package rescheduler wires the informer cache and a single policy controller.
package rescheduler

import (
	"context"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime/registry"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/policyconfig"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/policycontroller"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	kcache "k8s.io/client-go/tools/cache"
)

type Rescheduler struct {
	synced     []kcache.InformerSynced
	controller *policycontroller.PolicyController
	once       bool
}

// New registers the handlers before the caller starts the shared factory.
func New(client kubernetes.Interface, factory informers.SharedInformerFactory, c config.GodelReschedulerConfiguration) (*Rescheduler, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	handle := NewReschedulerForPolicy(c)
	policy, err := policyconfig.NewReschedulerPolicy(c.Policy, registry.NewInTreeRegistry(), handle)
	if err != nil {
		return nil, err
	}
	store := cache.NewWithParallelism(c.GPUResource, c.NodeParallelism)
	synced, err := addAllEventHandlers(factory, store)
	if err != nil {
		return nil, err
	}
	controller := policycontroller.New(store, handle, policy, client, c.DryRun)
	return &Rescheduler{synced: synced, controller: controller, once: c.Once}, nil
}

func (rs *Rescheduler) Run(ctx context.Context) error {
	if !kcache.WaitForCacheSync(ctx.Done(), rs.synced...) {
		return ctx.Err()
	}
	return rs.controller.Run(ctx, rs.once)
}

// RunOnce waits for the initial list and returns the first proposed move (nil if none).
// The returned Pod is detached from the cache. DryRun defaults to true.
func (rs *Rescheduler) RunOnce(ctx context.Context) (*api.PodMovement, error) {
	if !kcache.WaitForCacheSync(ctx.Done(), rs.synced...) {
		return nil, ctx.Err()
	}
	return rs.controller.RunRound(ctx)
}

// RunBatch returns the full plan including every Pod required to release a domain.
func (rs *Rescheduler) RunBatch(ctx context.Context) ([]api.PodMovement, error) {
	if !kcache.WaitForCacheSync(ctx.Done(), rs.synced...) {
		return nil, ctx.Err()
	}
	return rs.controller.RunBatch(ctx)
}
