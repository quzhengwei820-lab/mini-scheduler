package communicator

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestHandoffLimitsAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var inFlight, peak atomic.Int32
	started := make(chan struct{}, 3)
	allow := make(chan struct{})
	result := make(chan []error, 1)
	failed := errors.New("simulated API error")
	go func() {
		result <- Handoffs(ctx, NewParallelAPIServerCommunicator(3, nil), 10, func(i int) error {
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for v := peak.Load(); v < n && !peak.CompareAndSwap(v, n); v = peak.Load() {
			}
			if i < 3 {
				started <- struct{}{}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-allow:
				}
			}
			if i == 4 {
				return failed
			}
			return nil
		})
	}()
	for range 3 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("patches did not overlap")
		}
	}
	close(allow)
	errs := <-result
	if peak.Load() != 3 || len(errs) != 10 || errs[4] != failed || errs[9] != nil {
		t.Fatalf("peak %d: %v", peak.Load(), errs)
	}
	cancel()
	errs = Handoffs(ctx, NewInMemoryCommunicator(nil), 2, func(int) error { t.Fatal("sent cancelled request"); return nil })
	if errs[0] != context.Canceled || errs[1] != context.Canceled {
		t.Fatal(errs)
	}
}
