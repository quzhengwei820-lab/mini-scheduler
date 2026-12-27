// Package api is the contract between the policy controller and its plugins.
package api

import (
	"context"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	framework "mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
)

type PodMovement struct {
	Pod                          *v1.Pod
	PreviousNode, TargetNode     string
	PreviousCard, TargetCard     string
	PreviousDomain, TargetDomain string
	GangSlotDelta                int64               // Net change across domains for this step, including the receiver.
	SourceAfter, TargetAfter     framework.Resources // Projected requests, not observed allocations.
}

type DetectorResult struct {
	Pods []*v1.Pod
}

type ReschedulerFrameworkHandle interface {
	CheckMovementItem(*v1.Pod) bool
	FindNodesThatFitPod(*cache.ReschedulingSnapshot, *v1.Pod, []string) ([]string, error)
}

type DetectorPlugin interface {
	Name() string
	Detect(context.Context, *cache.ReschedulingSnapshot) (DetectorResult, error)
}

type AlgorithmPlugin interface {
	Name() string
	Reschedule(context.Context, *cache.ReschedulingSnapshot, DetectorResult) ([]PodMovement, error)
}
