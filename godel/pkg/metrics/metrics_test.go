package metrics

import (
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestDiagnostics(t *testing.T) {
	for _, addr := range []string{":6060", "0.0.0.0:10000", "example.org:6060", "[::]:1"} {
		if _, err := Start(t.Context(), addr); err == nil {
			t.Fatal(addr)
		}
	}
	enabled.Store(true)
	defer enabled.Store(false)
	stages.Clear()
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { defer Track("bind")() })
	}
	wg.Wait()
	w := httptest.NewRecorder()
	handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `mini_stage_calls_total{stage="bind"} 20`) || !strings.Contains(w.Body.String(), `mini_stage_active{stage="bind"} 0`) {
		t.Fatal(w.Body.String())
	}
}
