// Package communicator carries Pods from Dispatcher to Scheduler to Binder.
// The owner observes immutable informer objects. Only the API transport may
// issue parallel independent patches and Binding requests.
package communicator

import (
	"context"

	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

type Communicator interface {
	// Observe takes a complete raw informer view before each stage.
	Observe(pods []*v1.Pod) []*v1.Pod
	DispatchPod(ctx context.Context, pod *v1.Pod, scheduler string) error
	AssumePod(ctx context.Context, pod *v1.Pod, node *v1.Node) error
	RejectPod(ctx context.Context, pod *v1.Pod) error
	BindPod(ctx context.Context, pod *v1.Pod, nodeName string) error
	EvictPod(ctx context.Context, pod *v1.Pod) error
}

const (
	stateKey     = "mini-scheduler.io/pod-state"
	schedulerKey = "mini-scheduler.io/selected-scheduler"
	nodeKey      = "mini-scheduler.io/assumed-node"
	nodeUIDKey   = "mini-scheduler.io/assumed-node-uid"
)

func Target(pod *v1.Pod) (string, types.UID) {
	return pod.Annotations[nodeKey], types.UID(pod.Annotations[nodeUIDKey])
}

func managed(pod *v1.Pod, scheduler string) bool {
	return scheduler != "" && pod.Spec.SchedulerName == scheduler && pod.Spec.NodeName == "" &&
		pod.DeletionTimestamp == nil && podutil.Active(pod)
}

// Pending selects unbound Pods that may enter the handoff. Invalid metadata
// can be repaired by dispatching again for the Pod's own scheduler.
func Pending(pod *v1.Pod, scheduler string) bool {
	return managed(pod, scheduler) && len(pod.Spec.SchedulingGates) == 0 &&
		!Dispatched(pod, scheduler) && !Assumed(pod, scheduler)
}

func Dispatched(pod *v1.Pod, scheduler string) bool {
	name, uid := Target(pod)
	return managed(pod, scheduler) && pod.Annotations[schedulerKey] == scheduler &&
		pod.Annotations[stateKey] == "dispatched" && name == "" && uid == ""
}

func Assumed(pod *v1.Pod, scheduler string) bool {
	name, uid := Target(pod)
	return managed(pod, scheduler) && pod.Annotations[schedulerKey] == scheduler &&
		pod.Annotations[stateKey] == "assumed" && name != "" && uid != ""
}

// Both modes share the state machine and final API write. Only intermediate
// transitions differ: local overlay for AIO, Pod metadata for separate processes.
type stateStore interface {
	Observe([]*v1.Pod) []*v1.Pod
	write(context.Context, *v1.Pod, *v1.Node) error
}

type communicator struct {
	stateStore
	client coreclient.PodsGetter
}

func identified(pod *v1.Pod) bool {
	return pod.Namespace != "" && pod.Name != "" && pod.UID != "" && pod.ResourceVersion != ""
}

func (c *communicator) DispatchPod(ctx context.Context, pod *v1.Pod, scheduler string) error {
	if !identified(pod) || !Pending(pod, scheduler) {
		return apierrors.NewBadRequest("dispatch requires a pending Pod for this scheduler")
	}
	return c.write(ctx, pod, nil)
}

func (c *communicator) AssumePod(ctx context.Context, pod *v1.Pod, node *v1.Node) error {
	if !identified(pod) || !Dispatched(pod, pod.Spec.SchedulerName) || len(pod.Spec.SchedulingGates) != 0 ||
		node == nil || node.Name == "" || node.UID == "" {
		return apierrors.NewBadRequest("assume requires a dispatched Pod and a target Node with UID")
	}
	return c.write(ctx, pod, node)
}

func (c *communicator) RejectPod(ctx context.Context, pod *v1.Pod) error {
	if !identified(pod) || !Assumed(pod, pod.Spec.SchedulerName) {
		return apierrors.NewBadRequest("reject requires an assumed Pod")
	}
	return c.write(ctx, pod, nil)
}

func (c *communicator) BindPod(ctx context.Context, pod *v1.Pod, nodeName string) error {
	if !identified(pod) || nodeName == "" {
		return apierrors.NewBadRequest("binding requires Pod identity, resource version and a target node")
	}
	// Keep the assumption until the informer observes the committed binding.
	var annotations map[string]string
	if card := pod.Annotations[podutil.EGPUCardAnnotation]; card != "" {
		annotations = map[string]string{podutil.EGPUCardAnnotation: card}
	}
	return c.client.Pods(pod.Namespace).Bind(ctx, &v1.Binding{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID, ResourceVersion: pod.ResourceVersion, Annotations: annotations,
		},
		Target: v1.ObjectReference{Kind: "Node", Name: nodeName},
	}, metav1.CreateOptions{})
}

func (c *communicator) EvictPod(ctx context.Context, pod *v1.Pod) error {
	if !identified(pod) || pod.Spec.NodeName == "" {
		return apierrors.NewBadRequest("eviction requires a bound Pod, UID and resource version")
	}
	return podutil.Evict(ctx, c.client, pod)
}

// OutcomeUnknown reports whether an unsuccessful reply can leave a committed write.
func OutcomeUnknown(err error) bool {
	return err != nil &&
		!apierrors.IsConflict(err) && !apierrors.IsNotFound(err) && !apierrors.IsBadRequest(err) &&
		!apierrors.IsInvalid(err) && !apierrors.IsForbidden(err) && !apierrors.IsUnauthorized(err) &&
		!apierrors.IsTooManyRequests(err)
}
