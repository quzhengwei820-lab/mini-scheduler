package gpubinpacking

import (
	"context"
	"testing"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime"
)

func TestWholeDomainDrain(t *testing.T) {
	b := &TopologyBinPacking{Handle: testHandle{runtime.NewPodScheduler()}, TopologyKey: "rack", MaxMovements: 2}
	// The other occupied domain can absorb both tasks. Empty domains stay empty.
	objects := []any{node("a", "source"), node("b", "source"), node("c", "other"), node("d", "empty"),
		pod("p", "a", "1", true), pod("q", "b", "2", true), pod("fixed", "c", "5", false)}
	s := snapshot(objects...)
	got := plan(t, b, s)
	if len(got) != 2 || got[0].TargetNode != "c" || got[1].TargetNode != "c" || got[0].Pod.Name != "p" || got[1].Pod.Name != "q" {
		t.Fatalf("whole-domain plan: %+v", got)
	}
	if s.Infos["c"].Used.GPU != 5 {
		t.Fatal("receiver charge leaked into original snapshot")
	}
	b.MaxMovements = 1
	if len(plan(t, b, s)) != 0 {
		t.Fatal("movement limit allowed a partial drain")
	}
	b.MaxMovements = 2
	// The first move fits, but the second must see the first reservation.
	objects[6] = pod("fixed", "c", "6", false)
	if len(plan(t, b, snapshot(objects...))) != 0 {
		t.Fatal("overcommitted receiver or used an empty domain")
	}
	objects[6] = pod("fixed", "c", "4", false)
	objects = append(objects, pod("protected", "a", "1", false))
	if len(plan(t, b, snapshot(objects...))) != 0 {
		t.Fatal("attempted whole-domain drain with pinned GPUs")
	}
	b.TopologyKey = "not-present"
	if len(plan(t, b, s)) != 0 {
		t.Fatal("nodes missing topology label were grouped")
	}
}

func TestGangBenefit(t *testing.T) {
	b := &TopologyBinPacking{Handle: testHandle{runtime.NewPodScheduler()}, TopologyKey: "rack", MaxMovements: 4, GangCards: 8, GangPodCards: 4}
	// A has 3+4 free. Making one more card available on a1 creates an
	// eight-card Gang slot. Receiver c can absorb it without losing a slot.
	objects := []any{node("a1", "a"), node("a2", "a"), node("b", "b"), node("c", "c"),
		pod("p", "a1", "1", true), pod("q", "a1", "1", true), pod("pinned", "a1", "3", false), pod("pinned2", "a2", "4", false),
		pod("other", "c", "3", false)}
	s := snapshot(objects...)
	got := plan(t, b, s)
	if len(got) != 1 || got[0].Pod.Name != "p" || got[0].TargetNode != "c" {
		t.Fatalf("expected shortest positive-gain prefix: %+v", got)
	}
	// Only b remains as a receiver. Its eight usable GPUs would be lost.
	if len(plan(t, b, snapshot(append(objects, pod("full", "c", "5", false))...))) != 0 {
		t.Fatal("transferring a Gang slot is not an increase")
	}

	// A has only 2+5 free. Moving a single card to c leaves 3+5.
	// The sum reaches eight, but the first host cannot fit a four-card Pod.
	objects[5] = pod("q", "a1", "2", false)
	objects[7] = pod("pinned2", "a2", "3", false)
	if len(plan(t, b, snapshot(objects...))) != 0 {
		t.Fatal("pooled fragments from distinct nodes")
	}
}

func TestGangBenefitInsideOneDomain(t *testing.T) {
	b := &TopologyBinPacking{Handle: testHandle{runtime.NewPodScheduler()}, TopologyKey: "rack", MaxMovements: 1, GangCards: 4, GangPodCards: 4}
	s := snapshot(node("a", "rack1"), node("b", "rack1"),
		pod("move", "a", "1", true), pod("pin", "a", "4", false), pod("target", "b", "7", false))
	if moves := plan(t, b, s); len(moves) != 1 || moves[0].TargetNode != "b" {
		t.Fatalf("3+1 free should become 4+0: %+v", moves)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := b.Detect(ctx, s); err != context.Canceled {
		t.Fatalf("canceled detect: %v", err)
	}
	b.GangCards = 5
	detected, err := b.Detect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Reschedule(t.Context(), s, detected); err == nil {
		t.Fatal("accepted invalid Gang shape")
	}
}
