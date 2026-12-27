package api

type Victim struct {
	Pod      Pod
	Node     string
	Card     string // Observed physical card for a fractional GPU consumer.
	Priority int32
}

type PreemptionResult struct {
	Placements []Placement
	Victims    []Victim
	Reason     string
}

type PreSearchingPlugin interface {
	Plugin
	PreSearching(state *CycleState, gang Gang, priority int32) *PluginStatus
}

type VictimSearchingPlugin interface {
	Plugin
	VictimSearching(state *CycleState, victim Victim) *PluginStatus
}

// VictimSortingPlugin orders victims for reprieve. Earlier victims are
// restored first when doing so still permits the gang to fit.
type VictimSortingPlugin interface {
	Plugin
	SortVictims(state *CycleState, victims []Victim)
}
