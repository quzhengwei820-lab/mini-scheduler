package binder

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/communicator"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
)

type blockedBind struct {
	pod     *v1.Pod
	release chan error
}

// Every API request waits on its own barrier. No sleeps are needed to check
// how many requests were admitted or which snapshot receives their replies.
type blockingClient struct {
	communicator.Communicator
	started  chan blockedBind
	finished chan struct{}
	rejected []string // only touched by the owner
	active   atomic.Int32
}

func (c *blockingClient) BindPod(ctx context.Context, pod *v1.Pod, _ string) error {
	c.active.Add(1)
	defer c.active.Add(-1)
	call := blockedBind{pod: pod, release: make(chan error, 1)}
	c.started <- call
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-call.release:
		return err
	}
}

func (c *blockingClient) RejectPod(_ context.Context, pod *v1.Pod) error {
	c.rejected = append(c.rejected, pod.Name)
	return nil
}

func startBlocked(t *testing.T, workers int) (*Binder, *blockingClient, func()) {
	t.Helper()
	c := &blockingClient{started: make(chan blockedBind, 128), finished: make(chan struct{}, 128)}
	b := New(c, "mini", "nvidia.com/gpu")
	stop := b.Start(t.Context(), workers, func() { c.finished <- struct{}{} })
	t.Cleanup(stop)
	return b, c, stop
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a bind worker")
		panic("unreachable")
	}
}

func (c *blockingClient) finish(t *testing.T, task blockedBind, err error) {
	t.Helper()
	task.release <- err
	receive(t, c.finished)
}

func TestAsyncGangAdmissionAndCrossBatchConcurrency(t *testing.T) {
	b, c, _ := startBlocked(t, 2)
	n := target("3")
	a := subtreePod("a", "1", "workers:1/w1:2/train:1")
	x := subtreePod("x", "1", "workers:1/w1:2/eval:1")
	if !run(t, b, 0, n, a) || len(b.attempts) != 0 {
		t.Fatal("incomplete subtree submitted")
	}
	run(t, b, 1, n, a, x)
	first, second := receive(t, c.started), receive(t, c.started)
	if c.active.Load() != 2 || first.pod == second.pod {
		t.Fatal("siblings of an admitted group must be able to bind concurrently")
	}
	// The owner remains free to accept new work while both writes are blocked.
	y, z := assumed("y", ""), assumed("z", "")
	run(t, b, 2, n, a, x, y, z)
	if len(b.attempts) != 3 || len(b.pool.jobs) != 1 || !slices.Equal(c.rejected, []string{"z"}) {
		t.Fatalf("lost reservations or exceeded worker limit: %+v, rejected=%v", b.attempts, c.rejected)
	}
	c.finish(t, second, nil)
	third := receive(t, c.started)
	if third.pod != y || c.active.Load() != 2 {
		t.Fatalf("expected y to run before first group drained, got %s", third.pod.Name)
	}
	c.finish(t, third, nil)
	c.finish(t, first, nil)
	run(t, b, 3, n, a, x, y)
	for _, pod := range []*v1.Pod{a, x, y} {
		if !b.attempts[pod.UID].confirmed || b.attempts[pod.UID].pending != nil {
			t.Fatalf("missing confirmation for %s", pod.Name)
		}
	}
}

func TestAsyncPartialGangFailureReleasesOnlyRejectedPod(t *testing.T) {
	b, c, _ := startBlocked(t, 2)
	n := target("2")
	a, x := assumed("a", "2"), assumed("x", "2")
	run(t, b, 0, n, a, x)
	first, second := receive(t, c.started), receive(t, c.started)
	c.finish(t, first, apierrors.NewBadRequest("failed"))
	c.finish(t, second, nil)
	y := assumed("y", "")
	if !run(t, b, 1, n, a, x, y) || !slices.Equal(c.rejected, []string{first.pod.Name}) {
		t.Fatalf("unexpected rejection: %v", c.rejected)
	}
	if len(b.attempts) != 2 || !b.attempts[second.pod.UID].confirmed || receive(t, c.started).pod != y {
		t.Fatal("failed write not released or successful sibling replayed")
	}
}

func TestAsyncUnknownOutcomeReservesAndRetries(t *testing.T) {
	b, c, _ := startBlocked(t, 1)
	n := target("1")
	a, z := assumed("a", ""), assumed("z", "")
	run(t, b, 0, n, a)
	c.finish(t, receive(t, c.started), errors.New("response lost"))
	run(t, b, 0, n, a, z)
	if b.attempts[a.UID].pending != nil || !slices.Equal(c.rejected, []string{"z"}) {
		t.Fatal("uncertain attempt retried too early or lost reservation")
	}
	run(t, b, 1, n, a)
	c.finish(t, receive(t, c.started), apierrors.NewBadRequest("cannot prove the previous outcome"))
	run(t, b, 1, n, a)
	run(t, b, 2, n, a)
	if b.attempts[a.UID].pending != nil || b.attempts[a.UID].failures != 2 || len(c.rejected) != 1 {
		t.Fatal("definite retry error lost the earlier unknown outcome")
	}
	run(t, b, 3, n, a)
	c.finish(t, receive(t, c.started), nil)
	run(t, b, 4, n, a)
	if !b.attempts[a.UID].confirmed {
		t.Fatal("retry did not confirm reservation")
	}
}

func TestAsyncSupersededWriteAndQueuedTask(t *testing.T) {
	b, c, _ := startBlocked(t, 1)
	n := target("2")
	a, x := assumed("a", ""), assumed("x", "")
	run(t, b, 0, n, a, x)
	first := receive(t, c.started)
	if first.pod != a {
		t.Fatal("unexpected unit order")
	}
	newX := x.DeepCopy()
	newX.ResourceVersion = "2"
	run(t, b, 1, n, a, newX)
	first.release <- apierrors.NewBadRequest("obsolete")
	// Both a's reply and the canceled x write have now finished.
	receive(t, c.finished)
	receive(t, c.finished)
	next := receive(t, c.started)
	if next.pod != newX {
		t.Fatal("a superseded queued request reached the API")
	}
	newA := a.DeepCopy()
	newA.UID, newA.ResourceVersion = "a2", "2"
	run(t, b, 2, n, newA, newX)
	c.finish(t, next, nil)
	if len(c.rejected) != 0 || receive(t, c.started).pod != newA {
		t.Fatal("old reply affected the replacement")
	}
}

func TestAsyncInFlightCardIsReservedExactlyOnce(t *testing.T) {
	b, c, _ := startBlocked(t, 2)
	n := target("4")
	n.Status.Allocatable[podutil.ResourceMilliGPU] = resource.MustParse("2000")
	n.Status.Allocatable[podutil.ResourceGPUMemory] = resource.MustParse("160")
	n.Annotations = map[string]string{podutil.EGPUCardsAnnotation: `{"0":{"milliGPU":1000,"gpuMemory":80},"1":{"milliGPU":1000,"gpuMemory":80}}`}
	task := func(name, card string) *v1.Pod {
		p := assumed(name, "")
		p.Annotations[podutil.EGPUCardAnnotation] = card
		p.Spec.Containers = []v1.Container{{Name: "job", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
			podutil.ResourceMilliGPU: resource.MustParse("600"), podutil.ResourceGPUMemory: resource.MustParse("40"),
		}}}}
		return p
	}
	a, x, y := task("a", "0"), task("x", "0"), task("y", "1")
	run(t, b, 0, n, a)
	receive(t, c.started)
	run(t, b, 1, n, a, x, y)
	if !slices.Equal(c.rejected, []string{"x"}) || receive(t, c.started).pod != y {
		t.Fatalf("card accounting failed, rejected=%v", c.rejected)
	}
}

func TestAsyncQueueSaturationAndStop(t *testing.T) {
	b, c, stop := startBlocked(t, 1)
	n := target("100")
	pods := make([]*v1.Pod, 64)
	for i := range pods {
		pods[i] = assumed(fmt.Sprintf("p%02d", i), "64")
	}
	if !run(t, b, 0, n, pods...) || len(b.attempts) > cap(b.pool.jobs)+1 || len(c.rejected) > 0 {
		t.Fatal("saturated pool blocked the owner or dropped assumptions")
	}
	// Let this first batch drain, then revalidate and submit the remainder.
	limit := len(b.attempts)
	for i := range limit {
		request := receive(t, c.started)
		if request.pod != pods[i] {
			t.Fatalf("unexpected order at %d: %s", i, request.pod.Name)
		}
		c.finish(t, request, nil)
	}
	run(t, b, 1, n, pods...)
	if receive(t, c.started).pod != pods[limit] || len(b.attempts) != len(pods) {
		t.Fatal("saturated group did not continue from the first deferred task")
	}
	stop()
	if b.pool != nil || c.active.Load() != 0 || len(b.attempts) != limit+1 {
		t.Fatalf("worker or queued reservations survived shutdown: %d", len(b.attempts))
	}
}

func TestQueuedRecheckRetainsStartedBinding(t *testing.T) {
	for _, kind := range []string{"replacement", "taint", "new occupant", "cordon"} {
		t.Run(kind, func(t *testing.T) {
			b, c, _ := startBlocked(t, 1)
			n := target("2")
			a, x := assumed("a", ""), assumed("x", "")
			run(t, b, 0, n, a, x)
			first := receive(t, c.started)
			if first.pod != a {
				t.Fatal("unexpected queue order")
			}
			pods := []*v1.Pod{a, x}
			switch kind {
			case "replacement":
				n = n.DeepCopy()
				n.UID = "replacement"
			case "taint":
				n = n.DeepCopy()
				n.Spec.Taints = []v1.Taint{{Key: "dedicated", Effect: v1.TaintEffectNoSchedule}}
			case "cordon":
				n = n.DeepCopy()
				n.Spec.Unschedulable = true
			case "new occupant":
				foreign := assumed("unrelated", "")
				foreign.Spec.NodeName, foreign.Spec.SchedulerName = "n", "other"
				pods = append(pods, foreign)
			}
			run(t, b, 1, n, pods...)
			if b.attempts[a.UID].pending.ctx.Err() != nil || b.attempts[x.UID].pending.ctx.Err() == nil {
				t.Fatal("expected only queued work to be withdrawn")
			}
			c.finish(t, first, nil)
			receive(t, c.finished)
			run(t, b, 2, n, pods...)
			if !b.attempts[a.UID].confirmed || !slices.Equal(c.rejected, []string{"x"}) || len(c.started) != 0 {
				t.Fatalf("changed target caused wrong resolution: attempts=%+v rejected=%v", b.attempts, c.rejected)
			}
		})
	}
}
