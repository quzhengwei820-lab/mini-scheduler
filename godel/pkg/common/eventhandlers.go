// Package common shares the informer lifecycle across scheduler binaries.
package common

import (
	"context"
	"log/slog"
	"time"

	"mini-scheduler/godel/pkg/metrics"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
)

type Snapshot struct {
	Pods    []*v1.Pod
	Nodes   []*v1.Node
	Now     time.Time
	Changed bool
}

type Reconcile func(context.Context, Snapshot) (retry bool, err error)

// Signal coalesces events. A notifier never blocks an informer or a bind worker.
func Signal(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func Run(ctx context.Context, factory informers.SharedInformerFactory, reconcile Reconcile, due func(time.Time) bool) error {
	return RunWithWake(ctx, factory, reconcile, due, nil)
}

// RunWithWake keeps cache mutations on a single owner while bind workers run
// independently. A completion is not itself a resource change.
func RunWithWake(ctx context.Context, factory informers.SharedInformerFactory, reconcile Reconcile, due func(time.Time) bool, wake <-chan struct{}) error {
	ctx, cancel := context.WithCancel(ctx)
	defer factory.Shutdown()
	defer cancel()
	pods, nodes := factory.Core().V1().Pods(), factory.Core().V1().Nodes()
	dirty := make(chan struct{}, 1)
	mark := func(any) { Signal(dirty) }
	for _, inf := range []cache.SharedIndexInformer{pods.Informer(), nodes.Informer()} {
		if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc: mark, DeleteFunc: mark, UpdateFunc: func(old, newObj any) {
				if old != newObj {
					mark(newObj)
				}
			},
		}); err != nil {
			return err
		}
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), pods.Informer().HasSynced, nodes.Informer().HasSynced) {
		return ctx.Err()
	}
	slog.Info("Pod and Node caches synced")
	Signal(dirty)
	return runEvents(ctx, dirty, wake, due, func(changed bool) (bool, error) {
		defer metrics.Track("reconcile")()
		podList, err := pods.Lister().List(labels.Everything())
		if err != nil {
			return false, err
		}
		nodeList, err := nodes.Lister().List(labels.Everything())
		if err != nil {
			return false, err
		}
		return reconcile(ctx, Snapshot{Pods: podList, Nodes: nodeList, Now: time.Now(), Changed: changed})
	})
}

// Start the coalescing window on the FIRST event, never extend it. Under
// sustained traffic the owner can still make progress. The maintenance tick
// only services retry/backoff timers and does not gate new work.
func runEvents(ctx context.Context, dirty, wake <-chan struct{}, due func(time.Time) bool, run func(bool) (bool, error)) error {
	const batchWindow = 12 * time.Millisecond
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	retry := false
	for {
		changed := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-dirty:
			changed = true
		case <-wake:
		case now := <-tick.C:
			if !retry && (due == nil || !due(now)) {
				continue
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(batchWindow):
		}
		select {
		case <-dirty:
			changed = true
		default:
		}
		select {
		case <-wake:
		default:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var err error
		retry, err = run(changed)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.Warn("reconcile failed, retrying", "err", err)
			retry = true
		}
	}
}
