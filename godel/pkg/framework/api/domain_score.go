package api

// DomainScorePlugin ranks topology domains before ordinary node scores break
// ties. Its read-only input includes every node in the group and the current
// Gang branch's tentative allocations, including on non-candidate siblings.
type DomainScorePlugin interface {
	StatefulScorePlugin
	PreScoreDomains(state *CycleState, pod Pod, snapshot []NodeInfo, reserved map[string]Resources) *PluginStatus
}
