package queue

import (
	"log/slog"
	"math"
	"time"

	"mini-scheduler/godel/pkg/framework/api"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
)

const (
	GangAnnotation      = "mini-scheduler.io/gang"
	GangPathAnnotation  = "mini-scheduler.io/gang-path"
	MinMemberAnnotation = "mini-scheduler.io/min-member"
)

// Member stores a pending Pod and its prepared scheduling constraints.
type Member struct {
	Pod      *v1.Pod
	Requests api.Resources
	Affinity nodeaffinity.RequiredNodeAffinity
}

// Unit groups Pods that must satisfy a shared minimum membership.
type Unit struct {
	Tree       *api.GangGroup
	Key        string
	MinMember  int
	Bound      int
	unresolved bool
	invalid    bool
	Pending    map[string]Member
	created    time.Time
}

func GroupKey(pod *v1.Pod) string {
	if name := pod.Annotations[GangAnnotation]; name != "" {
		return pod.Namespace + "/gang/" + name
	}
	return pod.Namespace + "/pod/" + pod.Name
}

func MinMember(pod *v1.Pod) (int, bool) {
	name, hasName := pod.Annotations[GangAnnotation]
	value, hasMinimum := pod.Annotations[MinMemberAnnotation]
	_, hasPath := pod.Annotations[GangPathAnnotation]
	if !hasName && !hasMinimum && !hasPath {
		return 1, true
	}
	count, ok := positiveMinimum(value)
	return count, ok && validGroupName(name)
}

// Groups builds one unit per Gang or standalone Pod. An uncertain binding blocks
// the rest of the Gang until the scheduler observes its outcome.
func Groups(pods []*v1.Pod, name string, gpu v1.ResourceName, assumed func(types.UID) (confirmed, exists bool)) []*Unit {
	groups := make(map[string]*Unit)
	members := make(map[string][]*v1.Pod)
	bound := make(map[types.UID]bool)
	for _, pod := range pods {
		if !podutil.Active(pod) || pod.DeletionTimestamp != nil || pod.Spec.SchedulerName != name {
			continue
		}
		key := GroupKey(pod)
		group := groups[key]
		if group == nil {
			group = &Unit{Key: key, Pending: make(map[string]Member)}
			groups[key] = group
		}
		assigned := pod.Spec.NodeName != ""
		if !assigned {
			if confirmed, waiting := assumed(pod.UID); waiting {
				if !confirmed {
					group.unresolved = true
					continue
				}
				assigned = true
			}
		}
		if assigned {
			group.Bound++
			bound[pod.UID] = true
		} else {
			if len(pod.Spec.SchedulingGates) != 0 {
				continue
			}
			requests, list := podutil.PodRequests(pod, gpu)
			if err := podutil.UnsupportedPod(pod, list, gpu); err != nil {
				slog.Debug("pod pending", "pod", pod.Namespace+"/"+pod.Name, "reason", err)
				continue
			}
			group.Pending[string(pod.UID)] = Member{Pod: pod, Requests: requests, Affinity: nodeaffinity.GetRequiredNodeAffinity(pod)}
			if group.created.IsZero() || pod.CreationTimestamp.Time.Before(group.created) {
				group.created = pod.CreationTimestamp.Time
			}
		}
		minimum, valid := MinMember(pod)
		group.invalid = group.invalid || !valid || group.MinMember != 0 && group.MinMember != minimum
		group.MinMember = minimum
		if pod.Annotations[GangAnnotation] != "" {
			members[key] = append(members[key], pod)
		}
	}
	var queued []*Unit
	for _, group := range groups {
		if len(group.Pending) == 0 {
			continue
		}
		tree, err := BuildTree(members[group.Key], bound)
		group.Tree = tree
		group.invalid = group.invalid || err != nil
		if group.invalid {
			slog.Debug("invalid gang membership", "group", group.Key, "err", err)
		}
		queued = append(queued, group)
	}
	return queued
}

func PodPriority(pod *v1.Pod) int32 {
	if pod.Spec.Priority != nil {
		return *pod.Spec.Priority
	}
	return 0
}

// PreemptorPriority returns the lowest pending priority and whether every
// pending member permits preemption. Queue ordering always uses the priority.
func PreemptorPriority(group *Unit) (int32, bool) {
	priority := int32(math.MaxInt32)
	allowed := len(group.Pending) > 0
	for _, member := range group.Pending {
		pod := member.Pod
		priority = min(priority, PodPriority(pod))
		if pod.Spec.PreemptionPolicy != nil && *pod.Spec.PreemptionPolicy == v1.PreemptNever {
			allowed = false
		}
	}
	return priority, allowed
}
