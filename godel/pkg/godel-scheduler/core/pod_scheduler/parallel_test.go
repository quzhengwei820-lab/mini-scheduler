package podscheduler_test

import (
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/framework/api"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpubinpacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpushapepacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/networktopologydomain"
)

type barrier struct {
	started atomic.Int32
	ready   chan struct{}
}

// No node can finish until the three workers are concurrently executing the
// plugin. Returning PluginError makes a missing worker fail instead of hanging.
func (b *barrier) wait() *api.PluginStatus {
	switch b.started.Add(1) {
	case 1, 2:
		select {
		case <-b.ready:
		case <-time.After(3 * time.Second):
			return &api.PluginStatus{Code: api.PluginError, Reason: "parallel entry timed out"}
		}
	case 3:
		close(b.ready)
	}
	return nil
}

type concurrentProbe struct {
	filter, score barrier
}

func (*concurrentProbe) Name() string          { return "probe" }
func (*concurrentProbe) ConcurrentNodes() bool { return true }
func (p *concurrentProbe) Filter(_ *api.CycleState, _ api.Pod, _ api.NodeInfo) *api.PluginStatus {
	return p.filter.wait()
}
func (p *concurrentProbe) ScoreWithState(_ *api.CycleState, _ api.Pod, n api.NodeInfo) (int64, *api.PluginStatus) {
	return n.Generation % 2, p.score.wait()
}
func (p *concurrentProbe) NormalizeScore(_ *api.CycleState, _ api.Pod, scores []int64) *api.PluginStatus {
	if !slices.Equal(scores, []int64{0, 1, 0, 1, 0, 1}) {
		return &api.PluginStatus{Code: api.PluginError, Reason: "raw scores out of order"}
	}
	return nil
}

func TestParallelNodePassesPreserveOrder(t *testing.T) {
	probe := &concurrentProbe{filter: barrier{ready: make(chan struct{})}, score: barrier{ready: make(chan struct{})}}
	s := podscheduler.NewPodScheduler(probe)
	s.SetParallelism(3)
	nodes := make([]api.NodeInfo, 6)
	for i := range nodes {
		nodes[i].Generation = int64(i)
		nodes[i].Node.Name = fmt.Sprint(i)
	}
	var seen []string
	cycle, status := s.Prepare(api.Pod{}, nodes, func(_ api.Pod, n api.Node) bool {
		// An arbitrary user callback may maintain unprotected private state.
		seen = append(seen, n.Name)
		return true
	}, &api.Stats{}, true)
	if status != nil || !slices.Equal(seen, []string{"0", "1", "2", "3", "4", "5"}) {
		t.Fatalf("eligibility=%v filter=%+v", seen, status)
	}
	order, status := s.Rank(cycle, nil)
	if status != nil || len(order) != 6 {
		t.Fatalf("ranked=%d status=%+v", len(order), status)
	}
	for i, index := range []int{1, 3, 5, 0, 2, 4} {
		if order[i] != &nodes[index] {
			t.Fatalf("tie order %d got %q want %d", i, order[i].Node.Name, index)
		}
	}
}

func TestParallelPruneAndRankingMatchSerial(t *testing.T) {
	nodes := make([]api.NodeInfo, 1024)
	reserved := map[string]api.Resources{}
	for i := range nodes {
		name := fmt.Sprintf("n%d", i)
		nodes[i] = gpuNode(name, fmt.Sprintf("rack-%d", i/8), int64(i%9))
		nodes[i].Generation = 1
		if i%4 == 0 {
			reserved[name] = api.Resources{GPU: 2}
		}
	}
	run := func(workers int) ([]string, api.Stats) {
		s := podscheduler.NewPodScheduler(gpubinpacking.GPUBinPacking{}, gpushapepacking.GPUShapePacking{}, networktopologydomain.NetworkTopologyDomain{})
		s.SetParallelism(workers)
		snapshot := slices.Clone(nodes)
		pod := api.Pod{ID: "p", Requests: api.Resources{GPU: 2}}
		var stats api.Stats
		var names []string
		for attempt := range 3 {
			if attempt == 2 {
				snapshot[0].Generation++
				snapshot[0].Used = api.Resources{}
				s.ForgetNode(snapshot[1].Node.Name)
			}
			previous := stats
			cycle, status := s.Prepare(pod, snapshot, nil, &stats, true)
			if status != nil {
				t.Fatal(status)
			}
			switch attempt {
			case 0:
				if stats.FilterChecks != len(nodes) || stats.PruneHits != 0 {
					t.Fatal(stats)
				}
			case 1:
				if stats.PruneHits != len(nodes)-len(cycle.Nodes) {
					t.Fatal(stats)
				}
			case 2:
				if stats.PruneHits-previous.PruneHits != previous.PruneHits-2 {
					t.Fatal(stats)
				}
			}
			order, status := s.Rank(cycle, reserved)
			if status != nil {
				t.Fatal(status)
			}
			for _, node := range order {
				names = append(names, node.Node.Name)
			}
		}
		return names, stats
	}
	want, stats := run(1)
	for _, workers := range []int{0, 3, 8} {
		if got, counters := run(workers); !slices.Equal(got, want) || counters != stats {
			t.Fatalf("%d workers: order equal %v, stats %+v want %+v", workers, slices.Equal(got, want), counters, stats)
		}
	}
}

type errorProbe struct{ scoring bool }

func (*errorProbe) Name() string          { return "failure" }
func (*errorProbe) ConcurrentNodes() bool { return true }
func (p *errorProbe) Filter(_ *api.CycleState, _ api.Pod, n api.NodeInfo) *api.PluginStatus {
	if !p.scoring && n.Generation%3 == 1 {
		return &api.PluginStatus{Code: api.PluginError, Reason: n.Node.Name}
	}
	return nil
}
func (*errorProbe) ScoreWithState(_ *api.CycleState, _ api.Pod, n api.NodeInfo) (int64, *api.PluginStatus) {
	return 0, &api.PluginStatus{Code: api.PluginError, Reason: n.Node.Name}
}

func TestParallelErrorsUseFirstSnapshotIndex(t *testing.T) {
	nodes := make([]api.NodeInfo, 12)
	for i := range nodes {
		nodes[i].Node.Name = fmt.Sprint(i)
		nodes[i].Generation = int64(i)
	}
	probe := &errorProbe{}
	s := podscheduler.NewPodScheduler(probe)
	s.SetParallelism(4)
	stats := &api.Stats{}
	if _, status := s.Prepare(api.Pod{}, nodes, nil, stats, true); status == nil || status.Plugin != "failure" || status.Reason != "1" || stats.FilterChecks != 2 {
		t.Fatalf("unexpected failure: %+v, stats %+v", status, stats)
	}
	probe.scoring = true
	cycle, status := s.Prepare(api.Pod{}, nodes, nil, stats, true)
	if status != nil {
		t.Fatal(status)
	}
	if _, status = s.Rank(cycle, nil); status == nil || status.Plugin != "failure" || status.Reason != "0" {
		t.Fatalf("unexpected score failure: %+v", status)
	}
}

type legacyProbe struct{ seen []string }

func (*legacyProbe) Name() string { return "serial" }
func (p *legacyProbe) Filter(state *api.CycleState, _ api.Pod, n api.NodeInfo) *api.PluginStatus {
	state.Write("serial", n.Node.Name)
	p.seen = append(p.seen, n.Node.Name)
	return nil
}
func (p *legacyProbe) Score(_ api.Pod, n api.Node, _ api.Resources) int64 {
	p.seen = append(p.seen, n.Name)
	return 0
}

func TestParallelismLeavesLegacyPluginsSequential(t *testing.T) {
	p := &legacyProbe{}
	s := podscheduler.NewPodScheduler(p)
	s.SetParallelism(8)
	nodes := make([]api.NodeInfo, 10)
	var names []string
	for i := range nodes {
		nodes[i].Node.Name = fmt.Sprint(i)
		names = append(names, nodes[i].Node.Name)
	}
	cycle, status := s.Prepare(api.Pod{}, nodes, nil, &api.Stats{}, true)
	if status != nil {
		t.Fatal(status)
	}
	if _, status := s.Rank(cycle, nil); status != nil || !slices.Equal(p.seen, slices.Concat(names, names)) {
		t.Fatalf("order %v status %+v", p.seen, status)
	}
}
