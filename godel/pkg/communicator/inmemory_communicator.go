package communicator

import (
	"context"
	"fmt"

	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

// An entry without a target is dispatched. An entry with a target is assumed.
type overlay struct {
	version string
	node    string
	nodeUID types.UID
	card    string
	// Cache the immutable projected Pod until the informer replaces the
	// source object or a handoff replaces this entry.
	source, visible *v1.Pod
	seen            uint64
}

type inMemoryStore struct {
	entries map[types.UID]*overlay
	round   uint64
}

func NewInMemoryCommunicator(client coreclient.PodsGetter) Communicator {
	return &communicator{stateStore: &inMemoryStore{entries: make(map[types.UID]*overlay)}, client: client}
}

func (s *inMemoryStore) Observe(pods []*v1.Pod) []*v1.Pod {
	s.round++
	view := make([]*v1.Pod, len(pods))
	for i, pod := range pods {
		entry, exists := s.entries[pod.UID]
		valid := exists && entry.version == pod.ResourceVersion && managed(pod, pod.Spec.SchedulerName)
		view[i] = pod
		if valid {
			entry.seen = s.round
			if entry.source == pod && entry.visible != nil {
				view[i] = entry.visible
				continue
			}
		}
		// Never accept workflow metadata supplied by the workload in AIO.
		if !valid && pod.Annotations[stateKey] == "" && pod.Annotations[schedulerKey] == "" &&
			pod.Annotations[nodeKey] == "" && pod.Annotations[nodeUIDKey] == "" {
			continue
		}
		visible := pod.DeepCopy()
		view[i] = visible
		delete(visible.Annotations, stateKey)
		delete(visible.Annotations, schedulerKey)
		delete(visible.Annotations, nodeKey)
		delete(visible.Annotations, nodeUIDKey)
		if pod.Spec.NodeName == "" {
			delete(visible.Annotations, podutil.EGPUCardAnnotation)
		}
		if valid {
			entry.source, entry.visible = pod, visible
			if visible.Annotations == nil {
				visible.Annotations = make(map[string]string)
			}
			visible.Annotations[schedulerKey] = pod.Spec.SchedulerName
			visible.Annotations[stateKey] = "dispatched"
			if entry.node != "" {
				visible.Annotations[stateKey] = "assumed"
				visible.Annotations[nodeKey] = entry.node
				visible.Annotations[nodeUIDKey] = string(entry.nodeUID)
				if entry.card != "" {
					visible.Annotations[podutil.EGPUCardAnnotation] = entry.card
				}
			}
		}
	}
	for uid, entry := range s.entries {
		if entry.seen != s.round {
			delete(s.entries, uid)
		}
	}
	return view
}

func (s *inMemoryStore) write(ctx context.Context, pod *v1.Pod, node *v1.Node) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	previous, exists := s.entries[pod.UID]
	name, uid := Target(pod)
	if exists != (pod.Annotations[stateKey] != "") ||
		exists && (previous.version != pod.ResourceVersion || previous.node != name || previous.nodeUID != uid) {
		return fmt.Errorf("stale handoff for Pod %s/%s", pod.Namespace, pod.Name)
	}
	next := &overlay{version: pod.ResourceVersion}
	if node != nil {
		next.node, next.nodeUID = node.Name, node.UID
		next.card = pod.Annotations[podutil.EGPUCardAnnotation]
	}
	s.entries[pod.UID] = next
	return nil
}
