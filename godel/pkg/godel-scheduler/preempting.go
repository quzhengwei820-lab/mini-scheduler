package scheduler

import (
	"context"
	"log/slog"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	unitscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/unit_scheduler"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

type eviction struct {
	pod      *v1.Pod
	accepted bool
}

func (c *ScheduleDataSet) preempt(ctx context.Context, info *unitscheduler.UnitInfo, pods []*v1.Pod) (bool, error) {
	group, gang, ready, eligible := info.Unit, info.Gang, info.Nodes, info.Eligible
	priority, allowed := queue.PreemptorPriority(group)
	if !allowed || group.Bound >= gang.MinMember {
		return false, nil
	}
	var victims []api.Victim
	byID := make(map[string]*v1.Pod)
	for _, pod := range pods {
		node := ready[pod.Spec.NodeName]
		if node == nil || !podutil.Active(pod) || pod.DeletionTimestamp != nil ||
			pod.Spec.SchedulerName != c.name || pod.Annotations[queue.GangPathAnnotation] != "" || queue.GroupKey(pod) == group.Key || queue.PodPriority(pod) >= priority {
			continue
		}
		relevant := false
		for _, incoming := range gang.Pods {
			if eligible(incoming, api.Node{Name: node.Name}) {
				relevant = true
				break
			}
		}
		if relevant {
			requests, _ := podutil.PodRequests(pod, c.gpu)
			id := string(pod.UID)
			byID[id] = pod
			victims = append(victims, api.Victim{
				Pod: api.Pod{ID: id, Requests: requests}, Node: node.Name, Priority: queue.PodPriority(pod),
				Card: pod.Annotations[podutil.EGPUCardAnnotation],
			})
		}
	}
	plan, err := c.engine.PlanPreemption(gang, group.Bound, priority, victims, eligible)
	if err != nil {
		return false, err
	}
	if len(plan.Victims) == 0 && plan.Reason != "" {
		slog.Debug("preemption pending", "group", group.Key, "reason", plan.Reason)
	}
	for _, victim := range plan.Victims {
		pod := byID[victim.Pod.ID]
		if err := c.evict(ctx, pod); err != nil {
			return true, nil
		}
	}
	return false, nil
}

func (c *ScheduleDataSet) evict(ctx context.Context, pod *v1.Pod) error {
	err := c.comm.EvictPod(ctx, pod)
	if err == nil || communicator.OutcomeUnknown(err) {
		c.evictions[pod.UID] = eviction{pod: pod, accepted: err == nil}
	}
	if err != nil {
		slog.Debug("preemption eviction failed", "pod", pod.Namespace+"/"+pod.Name, "err", err)
		return err
	}
	slog.Info("preemption eviction accepted", "pod", pod.Namespace+"/"+pod.Name, "node", pod.Spec.NodeName)
	return nil
}

func (c *ScheduleDataSet) reconcileEvictions(ctx context.Context, seen map[types.UID]*v1.Pod) bool {
	retry := false
	for uid, attempt := range c.evictions {
		pod := seen[uid]
		switch {
		case pod == nil || !podutil.Active(pod) || pod.Spec.NodeName == "":
			delete(c.evictions, uid)
		case attempt.accepted || pod.DeletionTimestamp != nil:
			// The Pod consumes resources until it leaves the node.
		case pod.ResourceVersion != attempt.pod.ResourceVersion:
			delete(c.evictions, uid)
		default:
			retry = c.evict(ctx, attempt.pod) != nil || retry
		}
	}
	return retry
}
