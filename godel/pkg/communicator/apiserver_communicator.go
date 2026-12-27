package communicator

import (
	"context"
	"encoding/json"
	"sync"

	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

type apiServerStore struct {
	workers int
	mu      sync.Mutex // successful patch callbacks may publish assumptions concurrently
	client  coreclient.PodsGetter
	// Keep successful Assume patches visible until the watch catches up.
	pending map[types.UID]*v1.Pod
}

func NewAPIServerCommunicator(client coreclient.PodsGetter) Communicator {
	return NewParallelAPIServerCommunicator(1, client)
}

func NewParallelAPIServerCommunicator(workers int, client coreclient.PodsGetter) Communicator {
	return &communicator{stateStore: &apiServerStore{workers: max(1, min(128, workers)), client: client, pending: make(map[types.UID]*v1.Pod)}, client: client}
}

func (s *apiServerStore) Observe(pods []*v1.Pod) []*v1.Pod {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 {
		return pods
	}
	view := append([]*v1.Pod(nil), pods...)
	live := make(map[types.UID]*v1.Pod)
	for i, p := range pods {
		if assumed := s.pending[p.UID]; assumed != nil && assumed.ResourceVersion == p.ResourceVersion && Dispatched(p, p.Spec.SchedulerName) {
			view[i], live[p.UID] = assumed, assumed
		}
	}
	s.pending = live
	return view
}

func (s *apiServerStore) write(ctx context.Context, pod *v1.Pod, node *v1.Node) error {
	// A merge patch leaves unrelated metadata alone. A null value deletes a
	// rejected target. UID and resourceVersion protect against stale observations.
	annotations := map[string]any{
		schedulerKey: pod.Spec.SchedulerName, stateKey: "dispatched", nodeKey: nil, nodeUIDKey: nil, podutil.EGPUCardAnnotation: nil,
	}
	if node != nil {
		annotations[stateKey], annotations[nodeKey], annotations[nodeUIDKey] = "assumed", node.Name, node.UID
		if card := pod.Annotations[podutil.EGPUCardAnnotation]; card != "" {
			annotations[podutil.EGPUCardAnnotation] = card
		}
	}
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": pod.UID, "resourceVersion": pod.ResourceVersion, "annotations": annotations,
	}})
	if err != nil {
		return err
	}
	_, err = s.client.Pods(pod.Namespace).Patch(ctx, pod.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err == nil && node != nil {
		assumed := pod.DeepCopy()
		assumed.Annotations[stateKey] = "assumed"
		assumed.Annotations[nodeKey] = node.Name
		assumed.Annotations[nodeUIDKey] = string(node.UID)
		s.mu.Lock()
		s.pending[pod.UID] = assumed
		s.mu.Unlock()
	}
	return err
}
