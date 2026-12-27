package binder

import (
	"context"
	"sync"
	"sync/atomic"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-binder/framework"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
)

// The reconcile goroutine owns attempts, reservations and the communicator's
// overlay. Workers only perform BindPhase on a read-only admitted Pod. A reply
// belongs to exactly one attempt even if a UID is subsequently re-assumed.
type bindingCall struct {
	ctx    context.Context
	cancel context.CancelFunc
	pod    *v1.Pod
	node   string
	reply  chan error
	// The owner can withdraw queued work only before a worker claims it.
	claimed  atomic.Bool
	target   *v1.Node
	capacity api.Resources
}

type bindingPool struct {
	ctx  context.Context
	jobs chan *bindingCall
}

// SetWorkers configures standalone Run. Direct CheckAndBindUnits calls remain
// synchronous until Start, which keeps the one-shot demo and offline API simple.
func (b *Binder) SetWorkers(n int) { b.workers = n }

func (b *Binder) Run(ctx context.Context, factory informers.SharedInformerFactory) error {
	wake := make(chan struct{}, 1)
	stop := b.Start(ctx, b.workers, func() { common.Signal(wake) })
	defer stop()
	return common.RunWithWake(ctx, factory, func(ctx context.Context, view common.Snapshot) (bool, error) {
		return b.CheckAndBindUnits(ctx, b.comm.Observe(view.Pods), view.Nodes, view.Now)
	}, nil, wake)
}

// Start enables bounded, asynchronous binding until the returned stop function
// is called. Call both on the reconcile owner. wake must be non-blocking and
// safe for concurrent calls. Bind plugins must also support concurrent calls.
func (b *Binder) Start(parent context.Context, workers int, wake func()) func() {
	if b.pool != nil {
		panic("binding workers already started")
	}
	workers = max(1, workers)
	ctx, cancel := context.WithCancel(parent)
	// Decouple API latency from the next informer pass, but don't let the
	// worker queue grow with the total number of Pods in the cluster.
	pool := &bindingPool{ctx: ctx, jobs: make(chan *bindingCall, workers*32)}
	b.pool = pool
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return
				case call := <-pool.jobs:
					if !call.claimed.CompareAndSwap(false, true) || call.ctx.Err() != nil {
						call.reply <- framework.ErrPreBind // superseded before any API write
					} else {
						call.reply <- b.BindPhase(call.ctx, call.pod, call.node)
					}
					call.cancel()
					if wake != nil {
						wake()
					}
				}
			}
		})
	}
	return sync.OnceFunc(func() {
		cancel()
		wg.Wait()
		// Calls left in the buffer never reached the API. A previous ambiguous
		// attempt still owns its reservation if the Binder is restarted.
		close(pool.jobs)
		for call := range pool.jobs {
			a := b.attempts[call.pod.UID]
			if a.pending != call {
				continue
			}
			if a.failures == 0 {
				delete(b.attempts, call.pod.UID)
			} else {
				a.pending = nil
				b.attempts[call.pod.UID] = a
			}
		}
		b.pool = nil
	})
}

func (pool *bindingPool) submit(pod *v1.Pod, node *v1.Node, gpu v1.ResourceName) *bindingCall {
	if pool.ctx.Err() != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(pool.ctx)
	call := &bindingCall{
		ctx: ctx, cancel: cancel, pod: pod, node: node.Name, reply: make(chan error, 1),
		target: node, capacity: podutil.ResourceValues(node.Status.Allocatable, gpu),
	}
	select {
	case pool.jobs <- call:
		return call
	default:
		cancel()
		return nil
	}
}
