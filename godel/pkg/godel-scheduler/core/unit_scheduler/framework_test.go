package unitscheduler

import (
	"slices"
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
)

type stageProbe struct {
	t      *testing.T
	stages []string
}

func (p *stageProbe) Name() string { return "stageProbe" }

func (p *stageProbe) PreFilter(state *api.CycleState, pod api.Pod) *api.PluginStatus {
	p.stages = append(p.stages, "PreFilter:"+pod.ID)
	state.Write(p.Name(), pod.ID)
	return nil
}

func (p *stageProbe) Filter(state *api.CycleState, pod api.Pod, node api.NodeInfo) *api.PluginStatus {
	p.stages = append(p.stages, "Filter:"+node.Node.Name)
	if id, _ := state.Read(p.Name()); id != pod.ID {
		p.t.Fatalf("Filter saw state for %v, want %s", id, pod.ID)
	}
	if pod.ID == "blocked" {
		return &api.PluginStatus{Code: api.Unschedulable, Reason: "probe rejection"}
	}
	return nil
}

func (p *stageProbe) PostFilter(_ *api.CycleState, _ api.Pod, rejected map[string]*api.PluginStatus) *api.PluginStatus {
	p.stages = append(p.stages, "PostFilter")
	if len(rejected) != 2 || rejected["a"].Plugin != p.Name() || rejected["b"].Plugin != p.Name() {
		p.t.Fatalf("unexpected Filter failures: %+v", rejected)
	}
	return nil
}

func (p *stageProbe) PreScore(state *api.CycleState, pod api.Pod, nodes []api.NodeInfo) *api.PluginStatus {
	p.stages = append(p.stages, "PreScore")
	if id, _ := state.Read(p.Name()); len(nodes) != 2 || id != pod.ID {
		p.t.Fatalf("unexpected PreScore input: %+v, state=%v", nodes, id)
	}
	state.Write("preferredNode", nodes[1].Node.Name)
	return nil
}

func (p *stageProbe) ScoreWithState(state *api.CycleState, _ api.Pod, node api.NodeInfo) (int64, *api.PluginStatus) {
	p.stages = append(p.stages, "Score:"+node.Node.Name)
	if preferred, _ := state.Read("preferredNode"); preferred == node.Node.Name {
		return 1, nil
	}
	return 2, nil
}

func (p *stageProbe) NormalizeScore(_ *api.CycleState, _ api.Pod, scores []int64) *api.PluginStatus {
	p.stages = append(p.stages, "NormalizeScore")
	if !slices.Equal(scores, []int64{2, 1}) {
		p.t.Fatalf("unexpected raw scores: %v", scores)
	}
	scores[0], scores[1] = 0, 100
	return nil
}

func TestStagesAndCustomFilterFailures(t *testing.T) {
	probe := &stageProbe{t: t}
	s := NewUnitScheduler(probe)
	for _, name := range []string{"a", "b"} {
		addNode(t, s, api.Node{Name: name, Capacity: api.Resources{GPU: 1}})
	}
	blocked := api.Gang{ID: "blocked", MinMember: 1, Pods: []api.Pod{{ID: "blocked", Requests: api.Resources{GPU: 1}}}}
	result, err := s.Plan(blocked, 0, nil)
	if err != nil || result.Status != api.Pending {
		t.Fatalf("blocked result = %+v, %v", result, err)
	}

	allowed := blocked
	allowed.Pods = []api.Pod{{ID: "allowed", Requests: api.Resources{GPU: 1}}}
	result, err = s.Plan(allowed, 0, nil)
	if err != nil || len(result.Placements) != 1 || result.Placements[0].Node != "b" || result.Stats.PruneHits != 0 {
		t.Fatalf("normalized result = %+v, %v", result, err)
	}
	expected := []string{"PreFilter:blocked", "Filter:a", "Filter:b", "PostFilter",
		"PreFilter:allowed", "Filter:a", "Filter:b", "PreScore", "Score:a", "Score:b", "NormalizeScore"}
	if !slices.Equal(probe.stages, expected) {
		t.Fatalf("stages = %v, want %v", probe.stages, expected)
	}
}

func TestPlanPreemptionReprievesHigherPriorityVictims(t *testing.T) {
	s := NewUnitScheduler()
	addNode(t, s, api.Node{Name: "a", Capacity: api.Resources{GPU: 2}, ObservedUsage: api.Resources{GPU: 2}})
	addNode(t, s, api.Node{Name: "b", Capacity: api.Resources{GPU: 1}, ObservedUsage: api.Resources{GPU: 1}})
	pod := func(id string) api.Pod { return api.Pod{ID: id, Requests: api.Resources{GPU: 1}} }
	gang := api.Gang{ID: "training", MinMember: 2, Pods: []api.Pod{pod("p1"), pod("p2")}}
	lowA := api.Victim{Pod: pod("low-a"), Node: "a", Priority: 0}
	lowB := api.Victim{Pod: pod("low-b"), Node: "b", Priority: 10}
	keep := api.Victim{Pod: pod("keep"), Node: "a", Priority: 50}
	plan, err := s.PlanPreemption(gang, 0, 100, []api.Victim{lowA, lowB, keep}, nil)
	if err != nil || !slices.Equal(plan.Victims, []api.Victim{lowA, lowB}) || len(plan.Placements) != 2 {
		t.Fatalf("preemption plan = %+v, %v", plan, err)
	}
	plan, err = s.PlanPreemption(gang, 0, 10, []api.Victim{lowA, lowB, keep}, nil)
	if err != nil || len(plan.Victims) != 0 {
		t.Fatalf("fewer than two evictable slots: %+v, %v", plan, err)
	}
	result, err := s.Plan(gang, 0, nil)
	if err != nil || result.Status != api.Pending || result.Stats.PruneHits != 2 || result.Stats.FilterChecks != 2 {
		t.Fatalf("planning preemption mutated the base snapshot or prune cache: %+v, %v", result, err)
	}
}

func addNode(t *testing.T, scheduler *Scheduler, node api.Node) {
	t.Helper()
	if err := scheduler.UpsertNode(node); err != nil {
		t.Fatal(err)
	}
}
