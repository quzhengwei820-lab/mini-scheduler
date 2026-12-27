// Package metrics exposes process-wide stage timings and optional profiling.
// Stage names are constants in the code, never Pod, node or group identifiers.
package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type timer struct {
	calls   atomic.Int64
	elapsed atomic.Int64
	active  atomic.Int64
}

var stages sync.Map
var enabled atomic.Bool

func Track(stage string) func() {
	if !enabled.Load() {
		return func() {}
	}
	v, ok := stages.Load(stage)
	if !ok {
		v, _ = stages.LoadOrStore(stage, new(timer))
	}
	t := v.(*timer)
	t.active.Add(1)
	start := time.Now()
	return func() {
		t.elapsed.Add(time.Since(start).Nanoseconds())
		t.calls.Add(1)
		t.active.Add(-1)
	}
}

func expose(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var keys []string
	stages.Range(func(k, v any) bool { keys = append(keys, k.(string)); return true })
	slices.Sort(keys)
	for _, key := range keys {
		v, _ := stages.Load(key)
		t := v.(*timer)
		fmt.Fprintf(w, "mini_stage_calls_total{stage=%q} %d\nmini_stage_duration_seconds_total{stage=%q} %.9f\nmini_stage_active{stage=%q} %d\n", key, t.calls.Load(), key, float64(t.elapsed.Load())/1e9, key, t.active.Load())
	}
}

func handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", expose)
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	return mux
}

// Start serves one explicitly enabled loopback-only endpoint per process.
func Start(ctx context.Context, addr string) (func(), error) {
	if addr == "" {
		return func() {}, nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return nil, fmt.Errorf("diagnostics-address must be a loopback IP and port")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if !enabled.CompareAndSwap(false, true) {
		ln.Close()
		return nil, fmt.Errorf("diagnostics already running")
	}
	srv := &http.Server{Handler: handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	slog.Info("diagnostics enabled", "address", ln.Addr().String())
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			slog.Error("diagnostics server failed", "err", err)
		}
	}()
	stop := sync.OnceFunc(func() { enabled.Store(false); _ = srv.Close(); _ = ln.Close() })
	detach := context.AfterFunc(ctx, stop)
	return func() { detach(); stop() }, nil
}
