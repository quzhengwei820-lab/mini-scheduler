package communicator

import (
	"context"
	"sync"
	"sync/atomic"
)

// Handoffs parallelizes only independent HTTP patches. The in-memory overlay,
// custom communicators and resource accounting remain on their owning worker.
// Errors are returned in input order, including cancelled work.
func Handoffs(ctx context.Context, c Communicator, n int, write func(int) error) []error {
	workers := 1
	if impl, ok := c.(*communicator); ok {
		if api, ok := impl.stateStore.(*apiServerStore); ok {
			workers = min(n, api.workers)
		}
	}
	errs := make([]error, n)
	var next atomic.Int64
	run := func() {
		for {
			i := int(next.Add(1) - 1)
			if i >= n {
				return
			}
			if err := ctx.Err(); err != nil {
				errs[i] = err
				continue
			}
			errs[i] = write(i)
		}
	}
	if workers <= 1 {
		run()
		return errs
	}
	var wg sync.WaitGroup
	for range workers - 1 {
		wg.Go(run)
	}
	run()
	wg.Wait()
	return errs
}
