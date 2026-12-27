package runtime

import (
	"runtime"
	"sync"

	"mini-scheduler/godel/pkg/framework/api"
)

// ConcurrentPlugin opts into concurrent Filter and Score calls across nodes.
// These calls must only read CycleState and the plugin's own shared state.
// Legacy plugins keep sequential execution, including error short-circuiting.
type ConcurrentPlugin interface {
	ConcurrentNodes() bool
}

func concurrent(p api.Plugin) bool {
	plugin, ok := p.(ConcurrentPlugin)
	return ok && plugin.ConcurrentNodes()
}

// SetParallelism is called before starting the scheduling loop. Like the
// per-unit scheduler, the framework has a single owner between node passes.
func (f *Framework) SetParallelism(workers int) { f.workers = workers }

func (f *Framework) workersFor(n int) int {
	if f.workers > 0 {
		return min(f.workers, max(1, n))
	}
	// Godel caps node parallelism at 16. For Mini's small built-in plugins
	// avoid launching goroutines for a few dozen inexpensive operations.
	return min(16, runtime.GOMAXPROCS(0), max(1, n/256))
}

func (f *Framework) FilterWorkers(n int) int {
	if !f.parallelFilters {
		return 1
	}
	return f.workersFor(n)
}

// ForChunks assigns disjoint index ranges, with the caller handling one
// chunk. Callers publish results in snapshot order after all workers finish.
func ForChunks(n, workers int, apply func(worker, start, end int)) {
	var wg sync.WaitGroup
	for i := 1; i < workers; i++ {
		wg.Go(func() { apply(i, i*n/workers, (i+1)*n/workers) })
	}
	apply(0, 0, n/workers)
	wg.Wait()
}
