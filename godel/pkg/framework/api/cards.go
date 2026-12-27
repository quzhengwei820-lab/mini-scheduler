package api

import (
	"cmp"
	"slices"
)

// CardSet is sorted by ID. A request must fit both dimensions of ONE card.
type CardSet []Card

type Card struct {
	ID             string
	Capacity, Used Resources
}

func (r Resources) IsEGPU() bool      { return r.MilliGPU != 0 || r.GPUMemory != 0 }
func (r Resources) Device() Resources { return Resources{MilliGPU: r.MilliGPU, GPUMemory: r.GPUMemory} }
func (c Card) Free() Resources        { return c.Capacity.Sub(c.Used) }

func (n Node) Equal(other Node) bool {
	a, b := n.Cards, other.Cards
	n.Cards, other.Cards = nil, nil
	return n == other && (a == b || a != nil && b != nil && slices.Equal(*a, *b))
}

// WithUsage returns a new allocation. A failed reservation/release never
// modifies the snapshot, another search branch or the original informer view.
func (cards *CardSet) WithUsage(id string, delta Resources) (*CardSet, bool) {
	if cards != nil && id != "" {
		for i, c := range *cards {
			if c.ID != id {
				continue
			}
			next := c.Used.Add(delta.Device())
			if !next.Valid() || !next.Fits(c.Capacity) {
				return nil, false
			}
			copy := slices.Clone(*cards)
			copy[i].Used = next
			return &copy, true
		}
	}
	return nil, false
}

func (cards *CardSet) accepts(req Resources) bool {
	return cards != nil && req.MilliGPU > 0 && req.GPUMemory > 0 && req.GPU == 0
}

// Candidates prefers an already used card, then the smallest remaining
// compute and memory. Keep all choices for Gang backtracking.
func (cards *CardSet) Candidates(req Resources) []Card {
	if !cards.accepts(req) {
		return nil
	}
	var choices []Card
	for _, c := range *cards {
		if req.Device().Fits(c.Free()) {
			choices = append(choices, c)
		}
	}
	slices.SortStableFunc(choices, compareCards)
	return choices
}

// CanFit stops after the first feasible card. A Filter call only needs a
// yes/no answer, while scoring and placement care which card is best.
func (cards *CardSet) CanFit(req Resources) bool {
	if !cards.accepts(req) {
		return false
	}
	for _, c := range *cards {
		if req.Device().Fits(c.Free()) {
			return true
		}
	}
	return false
}

// BestFit returns the same first choice as Candidates, without allocating or
// sorting the alternative cards needed only when the Gang search backtracks.
func (cards *CardSet) BestFit(req Resources) (Card, bool) {
	if !cards.accepts(req) {
		return Card{}, false
	}
	device := req.Device()
	var best Card
	found := false
	for _, c := range *cards {
		if device.Fits(c.Free()) && (!found || compareCards(c, best) < 0) {
			best, found = c, true
		}
	}
	return best, found
}

func compareCards(a, b Card) int {
	if a.Used.IsEGPU() != b.Used.IsEGPU() {
		if a.Used.IsEGPU() {
			return -1
		}
		return 1
	}
	x, y := a.Free(), b.Free()
	if x.MilliGPU != y.MilliGPU {
		return cmp.Compare(x.MilliGPU, y.MilliGPU)
	}
	if x.GPUMemory != y.GPUMemory {
		return cmp.Compare(x.GPUMemory, y.GPUMemory)
	}
	return cmp.Compare(a.ID, b.ID)
}
