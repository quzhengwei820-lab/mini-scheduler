package unitscheduler

import (
	"fmt"
	"slices"
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
)

func nestedGang(minimum int, children ...*api.GangGroup) api.Gang {
	tree := &api.GangGroup{ID: "root", MinMember: minimum, Children: children}
	g := api.Gang{ID: tree.ID, MinMember: minimum, Tree: tree}
	var add func(*api.GangGroup)
	add = func(u *api.GangGroup) {
		for _, id := range u.Pods {
			g.Pods = append(g.Pods, api.Pod{ID: id, Requests: api.Resources{GPU: 1}})
		}
		for _, child := range u.Children {
			add(child)
		}
	}
	add(tree)
	return g
}

func leaf(id string, minimum int, pods ...string) *api.GangGroup {
	return &api.GangGroup{ID: id, MinMember: minimum, Pods: pods}
}

func TestParentsCountDirectChildren(t *testing.T) {
	// Two ready leaves in the first worker still contribute only one
	// successful child to the workerset. The second worker needs both roles.
	role := leaf("second/role2", 2, "d")
	set := &api.GangGroup{ID: "workers", MinMember: 2, Children: []*api.GangGroup{
		{ID: "first", MinMember: 2, Children: []*api.GangGroup{leaf("first/role1", 1, "a"), leaf("first/role2", 1, "b")}},
		{ID: "second", MinMember: 2, Children: []*api.GangGroup{leaf("second/role1", 1, "c"), role}},
	}}
	g := nestedGang(1, set)
	s := NewUnitScheduler()
	addNode(t, s, api.Node{Name: "node", Capacity: api.Resources{GPU: 4}})
	if got := plan(t, s, g); got.Status != api.Pending || len(got.Placements) != 0 {
		t.Fatalf("partial workerset: %+v", got)
	}
	// One bound Pod in another role cannot satisfy role2's shortfall.
	set.Children[0].Children[0].Bound = 1
	if got, err := s.Plan(g, 1, nil); err != nil || got.Status != api.Pending || len(got.Placements) != 0 {
		t.Fatalf("counted a bound Pod in the wrong leaf: %+v, %v", got, err)
	}
	role.Bound = 1
	got, err := s.Plan(g, 2, nil)
	if err != nil || got.Status != api.Scheduled || len(got.Placements) != 4 || got.Remaining != 0 {
		t.Fatalf("expected complete workerset: %+v, %v", got, err)
	}
}

func TestSubtreeRollbackRestoresCardAndScalarCapacity(t *testing.T) {
	s := NewUnitScheduler()
	card := api.Resources{MilliGPU: 1000, GPUMemory: 80}
	cards := api.CardSet{{ID: "device", Capacity: card}}
	addNode(t, s, api.Node{Name: "node", Capacity: card, Cards: &cards})
	g := nestedGang(1,
		&api.GangGroup{ID: "requires-two", MinMember: 2, Children: []*api.GangGroup{leaf("first", 1, "a"), leaf("second", 1, "b")}},
		leaf("alternative", 1, "c"))
	for i := range g.Pods {
		g.Pods[i].Requests = card
	}
	for range 2 {
		got := plan(t, s, g)
		want := []api.Placement{{Pod: "c", Node: "node", Card: "device"}}
		if got.Status != api.Scheduled || got.Remaining != 2 || !slices.Equal(got.Placements, want) || cards[0].Used.IsEGPU() {
			t.Fatalf("rejected child leaked a reservation: %+v", got)
		}
	}
}

func TestNestedSiblingBacktracksNode(t *testing.T) {
	s := NewUnitScheduler()
	for _, n := range []string{"a", "b"} {
		addNode(t, s, api.Node{Name: n, Capacity: api.Resources{GPU: 1}})
	}
	g := nestedGang(2, leaf("flexible", 1, "x"), leaf("pinned", 1, "y"))
	got, err := s.Plan(g, 0, func(pod api.Pod, node api.Node) bool { return pod.ID != "y" || node.Name == "a" })
	want := []api.Placement{{Pod: "x", Node: "b"}, {Pod: "y", Node: "a"}}
	if err != nil || got.Status != api.Scheduled || !slices.Equal(got.Placements, want) {
		t.Fatalf("sibling could not revise earlier placement: %+v, %v", got, err)
	}
}

func TestNestedExpansionAfterSiblingMinima(t *testing.T) {
	g := nestedGang(2, leaf("primary", 1, "a", "b"), leaf("required", 1, "c"), leaf("optional", 2, "d", "e"))
	for _, tc := range []struct {
		capacity int64
		want     string
	}{
		{1, ""}, {2, "ac"}, {3, "acb"}, {4, "acde"}, {5, "acdeb"},
	} {
		s := NewUnitScheduler()
		addNode(t, s, api.Node{Name: "n", Capacity: api.Resources{GPU: tc.capacity}})
		got := plan(t, s, g)
		var pods string
		for _, p := range got.Placements {
			pods += p.Pod
		}
		if pods != tc.want || (got.Status == api.Scheduled) != (tc.want != "") || got.Remaining != len(g.Pods)-len(tc.want) {
			t.Fatalf("capacity %d want %q, got %+v", tc.capacity, tc.want, got)
		}
	}
}

type tryEachNodeGroup struct{}

func (tryEachNodeGroup) Name() string { return "tryEachNodeGroup" }
func (tryEachNodeGroup) Grouping(_ *api.CycleState, _ api.Gang, nodes []api.NodeInfo) ([]api.NodeGroup, *api.PluginStatus) {
	var groups []api.NodeGroup
	for _, n := range nodes {
		groups = append(groups, api.NodeGroup{Name: n.Node.Name, Nodes: []api.NodeInfo{n}})
	}
	return groups, nil
}

func TestTreePlacementCannotSpanNodeGroups(t *testing.T) {
	s := NewUnitScheduler(tryEachNodeGroup{})
	for _, n := range []string{"a", "b"} {
		addNode(t, s, api.Node{Name: n, Capacity: api.Resources{GPU: 1}})
	}
	g := nestedGang(2, leaf("one", 1, "x"), leaf("two", 1, "y"))
	if got := plan(t, s, g); got.Status != api.Pending || len(got.Placements) != 0 {
		t.Fatalf("combined distinct groups: %+v", got)
	}
	addNode(t, s, api.Node{Name: "b", Capacity: api.Resources{GPU: 2}})
	if got := plan(t, s, g); got.Status != api.Scheduled || len(got.Placements) != 2 || got.Placements[0].Node != "b" || got.Placements[1].Node != "b" {
		t.Fatalf("fallback failed: %+v", got)
	}
}

func TestNestedInputValidationAndHandoff(t *testing.T) {
	g := nestedGang(1, leaf("a", 1, "pod"))
	unit := &queue.Unit{Key: g.ID, MinMember: g.MinMember, Tree: g.Tree, Pending: map[string]queue.Member{"pod": {}}}
	if NewUnitInfo(unit, nil).Gang.Tree != g.Tree {
		t.Fatal("queue membership discarded")
	}
	s := NewUnitScheduler()
	for _, child := range []*api.GangGroup{nil, g.Tree, leaf("bad", 1, "pod"), leaf("bad", 1, "unknown")} {
		g.Tree.Children = append(g.Tree.Children[:1], child)
		if _, err := s.Plan(g, 0, nil); err == nil {
			t.Fatalf("accepted missing, repeated or cyclic membership: %+v", child)
		}
	}
}

func TestFlowTreePreparesEachMemberOnce(t *testing.T) {
	var intermediate []*api.GangGroup
	for i := range 10 {
		u := &api.GangGroup{ID: fmt.Sprintf("i%d", i), MinMember: 10}
		for j := range 10 {
			l := leaf(fmt.Sprintf("%s/l%d", u.ID, j), 10)
			for k := range 10 {
				l.Pods = append(l.Pods, fmt.Sprintf("%s/p%d", l.ID, k))
			}
			u.Children = append(u.Children, l)
		}
		intermediate = append(intermediate, u)
	}
	g := nestedGang(10, intermediate...)
	s := NewUnitScheduler()
	for i := range 200 {
		addNode(t, s, api.Node{Name: fmt.Sprintf("n-%03d", i), Capacity: api.Resources{GPU: 8}})
	}
	got := plan(t, s, g)
	if got.Status != api.Scheduled || len(got.Placements) != 1000 || got.Stats.FilterChecks != 200_000 || got.Stats.SearchSteps != 1000 {
		t.Fatalf("Flow status=%s placements=%d stats=%+v", got.Status, len(got.Placements), got.Stats)
	}
}
