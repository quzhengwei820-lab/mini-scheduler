package scheduler

import (
	"time"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// The owner reconciles immutable informer objects by identity. A different
// overlay pointer is a change even when Kubernetes resourceVersion is unchanged.
type indexedPod struct {
	pod         *v1.Pod
	round       uint64
	node, group string
	assumed     bool
	request     api.Resources
}

type podIndex struct {
	round     uint64
	byUID     map[types.UID]*indexedPod
	groups    map[string]map[types.UID]*indexedPod
	consumers map[string]map[types.UID]*indexedPod
	nodes     map[string]*v1.Node
}

func newPodIndex() *podIndex {
	return &podIndex{
		byUID:     make(map[types.UID]*indexedPod),
		groups:    make(map[string]map[types.UID]*indexedPod),
		consumers: make(map[string]map[types.UID]*indexedPod),
		nodes:     make(map[string]*v1.Node),
	}
}

// Both old and new keys are dirty on a move. Keep no empty buckets.
func updateBucket(buckets map[string]map[types.UID]*indexedPod, key string, item *indexedPod, add bool, dirty map[string]bool) {
	if key == "" {
		return
	}
	dirty[key] = true
	if add {
		if buckets[key] == nil {
			buckets[key] = make(map[types.UID]*indexedPod)
		}
		buckets[key][item.pod.UID] = item
	} else {
		delete(buckets[key], item.pod.UID)
		if len(buckets[key]) == 0 {
			delete(buckets, key)
		}
	}
}

func (d *ScheduleDataSet) syncPods(pods []*v1.Pod, now time.Time) map[string]bool {
	x := d.observed
	x.round++
	released := false
	dirtyGroups, dirtyNodes := make(map[string]bool), make(map[string]bool)
	change := func(item *indexedPod, add bool) {
		updateBucket(x.groups, item.group, item, add, dirtyGroups)
		updateBucket(x.consumers, item.node, item, add, dirtyNodes)
	}
	for _, p := range pods {
		if !podutil.Active(p) {
			continue
		}
		old := x.byUID[p.UID]
		if old != nil {
			if old.pod == p {
				old.round = x.round
				continue
			}
			// A local Assume followed by Reject can occur between two
			// observations without an informer event or version change.
			if old.node == "" && old.group != "" && p.ResourceVersion == old.pod.ResourceVersion && communicator.Dispatched(p, d.name) {
				released = true
			}
			change(old, false)
		}
		item := &indexedPod{pod: p, round: x.round, node: p.Spec.NodeName, assumed: communicator.Assumed(p, d.name)}
		if item.assumed {
			item.node, _ = communicator.Target(p)
		}
		if item.node != "" {
			item.request, _ = podutil.PodRequests(p, d.gpu)
		}
		if p.Spec.SchedulerName == d.name && p.DeletionTimestamp == nil &&
			(item.node != "" || communicator.Dispatched(p, d.name)) &&
			(item.node == "" || p.Annotations[queue.GangAnnotation] != "") {
			item.group = queue.GroupKey(p)
		}
		x.byUID[p.UID] = item
		change(item, true)
	}
	for uid, old := range x.byUID {
		if old.round != x.round {
			change(old, false)
			delete(x.byUID, uid)
		}
	}
	if released {
		d.queue.Activate(now)
	}
	if len(dirtyGroups) > 0 {
		var members []*v1.Pod
		for key := range dirtyGroups {
			// No pending members means no scheduling work, even for a large
			// partially bound tree. Bound members stay indexed for later arrivals.
			group := x.groups[key]
			for _, item := range group {
				if item.node == "" {
					for _, member := range group {
						members = append(members, member.pod)
					}
					break
				}
			}
		}
		units := queue.Groups(members, d.name, d.gpu, func(uid types.UID) (bool, bool) { return false, x.byUID[uid].assumed })
		d.queue.SyncChanged(dirtyGroups, units, now)
	}
	return dirtyNodes
}
