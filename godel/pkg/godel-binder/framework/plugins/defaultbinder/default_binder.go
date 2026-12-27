package defaultbinder

import (
	"context"
	"log/slog"

	"mini-scheduler/godel/pkg/communicator"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

type DefaultBinder struct {
	Communicator communicator.Communicator
}

func (DefaultBinder) Name() string { return "DefaultBinder" }

func (b DefaultBinder) Bind(ctx context.Context, pod *v1.Pod, node string) error {
	return b.Communicator.BindPod(ctx, pod, node)
}

type BindingPreconditions struct{}

func (BindingPreconditions) Name() string { return "BindingPreconditions" }

func (BindingPreconditions) PreBind(_ context.Context, pod *v1.Pod, node string) error {
	if pod.Name == "" || pod.Namespace == "" || pod.UID == "" || pod.ResourceVersion == "" || node == "" {
		return apierrors.NewBadRequest("binding requires Pod identity, resource version and a target node")
	}
	return nil
}

type BindingLog struct{}

func (BindingLog) Name() string { return "BindingLog" }

func (BindingLog) PostBind(_ context.Context, pod *v1.Pod, node string) {
	fields := []any{"pod", pod.Namespace + "/" + pod.Name, "node", node}
	if card := pod.Annotations[podutil.EGPUCardAnnotation]; card != "" {
		fields = append(fields, "card", card)
	}
	slog.Debug("bound pod", fields...)
}
