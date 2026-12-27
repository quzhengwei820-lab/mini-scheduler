package rescheduler

import (
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const RescheduleLabel = "mini-scheduler.io/reschedule"

type ReschedulerForPolicy struct {
	*runtime.PodScheduler
	config config.GodelReschedulerConfiguration
}

func NewReschedulerForPolicy(c config.GodelReschedulerConfiguration) *ReschedulerForPolicy {
	s := runtime.NewPodScheduler()
	s.SetParallelism(c.NodeParallelism)
	return &ReschedulerForPolicy{PodScheduler: s, config: c}
}

// CheckMovementItem is applied during detection and again before execution.
func (h *ReschedulerForPolicy) CheckMovementItem(p *v1.Pod) bool {
	owner := metav1.GetControllerOfNoCopy(p)
	if owner == nil || owner.APIVersion != "apps/v1" || owner.Kind != "ReplicaSet" || owner.Name == "" || owner.UID == "" ||
		p.UID == "" || p.ResourceVersion == "" || p.DeletionTimestamp != nil || p.Status.Phase != v1.PodRunning ||
		p.Spec.NodeName == "" || p.Spec.SchedulerName != h.config.SchedulerName || len(p.Spec.SchedulingGates) != 0 ||
		(h.config.Namespace != "" && p.Namespace != h.config.Namespace) || p.Labels[RescheduleLabel] != "true" ||
		p.Annotations[queue.GangAnnotation] != "" || p.Annotations[queue.MinMemberAnnotation] != "" ||
		p.Annotations[queue.GangPathAnnotation] != "" {
		return false
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type == v1.PodReady && cond.Status == v1.ConditionTrue {
			_, requests := podutil.PodRequests(p, h.config.GPUResource)
			return podutil.UnsupportedPod(p, requests, h.config.GPUResource) == nil
		}
	}
	return false
}
