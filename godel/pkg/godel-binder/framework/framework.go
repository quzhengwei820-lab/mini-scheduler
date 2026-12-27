package framework

import (
	"context"
	"errors"
	"fmt"

	"mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
)

// ErrPreBind indicates that no Binding request reached the API.
var ErrPreBind = errors.New("PreBind")

type PreBindPlugin interface {
	api.Plugin
	PreBind(ctx context.Context, pod *v1.Pod, node string) error
}

type BindPlugin interface {
	api.Plugin
	Bind(ctx context.Context, pod *v1.Pod, node string) error
}

type PostBindPlugin interface {
	api.Plugin
	PostBind(ctx context.Context, pod *v1.Pod, node string)
}

type Framework struct {
	preBind  []PreBindPlugin
	bind     BindPlugin
	postBind []PostBindPlugin
}

func New(binder BindPlugin, plugins ...api.Plugin) *Framework {
	f := &Framework{bind: binder}
	for _, plugin := range plugins {
		if p, ok := plugin.(PreBindPlugin); ok {
			f.preBind = append(f.preBind, p)
		}
		if p, ok := plugin.(PostBindPlugin); ok {
			f.postBind = append(f.postBind, p)
		}
	}
	return f
}

func (f *Framework) Run(ctx context.Context, pod *v1.Pod, node string) error {
	for _, plugin := range f.preBind {
		if err := plugin.PreBind(ctx, pod, node); err != nil {
			return fmt.Errorf("%w plugin %q: %w", ErrPreBind, plugin.Name(), err)
		}
	}
	if err := f.bind.Bind(ctx, pod, node); err != nil {
		return fmt.Errorf("Bind plugin %q: %w", f.bind.Name(), err)
	}
	for _, plugin := range f.postBind {
		plugin.PostBind(ctx, pod, node)
	}
	return nil
}
