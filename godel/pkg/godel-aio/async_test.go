package aio

import (
	"context"
	"net/http"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
)

// Simulate a slow API server without serializing fake.Clientset's reactor lock.
// A second Gang is admitted while the first is still waiting for its reply.
// The outstanding requests must consume all capacity in both snapshots.
func TestOverlappingPassesReserveOutstandingBindings(t *testing.T) {
	incoming := make(chan string, 8)
	release := make(chan struct{})
	f := bindingFixture(t, func(b v1.Binding) int {
		incoming <- b.Name
		<-release
		return http.StatusCreated
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	stop := f.binder.Start(ctx, 2, nil)
	defer stop()
	defer close(release)
	a, b, c := testPod("a"), testPod("b"), testPod("c")
	for _, p := range []*v1.Pod{a, b, c} {
		p.Annotations = map[string]string{"mini-scheduler.io/gang": p.Name, "mini-scheduler.io/min-member": "1"}
	}
	n := testNode("n", "2")
	step := func(pods ...*v1.Pod) {
		t.Helper()
		if _, err := f.reconcile(ctx, pods, []*v1.Node{n}); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []string{"a", "b"} {
		step([]*v1.Pod{a, b}[:i+1]...)
		select {
		case got := <-incoming:
			if got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatal("scheduling blocked behind a pending Binding")
		}
	}
	step(a, b, c)
	visible := f.comm.Observe([]*v1.Pod{a, b, c})
	if visible[2].Annotations["mini-scheduler.io/assumed-node"] != "" {
		t.Fatal("overcommitted in-flight resources")
	}
}
