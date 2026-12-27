package common

import (
	"context"
	"testing"
	"time"
)

func TestBoundedEventCoalescingAndWake(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dirty, wake := make(chan struct{}, 1), make(chan struct{}, 1)
	for range 1000 {
		Signal(dirty)
	}
	out := make(chan bool, 4)
	done := make(chan error, 1)
	go func() {
		done <- runEvents(ctx, dirty, wake, nil, func(changed bool) (bool, error) {
			out <- changed
			if changed {
				Signal(wake)
			}
			return false, nil
		})
	}()
	for _, want := range []bool{true, false} {
		select {
		case got := <-out:
			if got != want {
				t.Fatalf("changed=%t want %t", got, want)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("waiting for polling tick or lost wakeup")
		}
	}
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatal(err)
	}
}
