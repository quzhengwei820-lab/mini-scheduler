package api

// Plugin is a named scheduling extension.
type Plugin interface {
	Name() string
}

// ScorePlugin ranks feasible nodes. Score returns a value from 0 to 100.
// used includes existing allocations and reservations in the current branch.
type ScorePlugin interface {
	Plugin
	Score(pod Pod, node Node, used Resources) int64
}

type PreFilterPlugin interface {
	Plugin
	PreFilter(state *CycleState, pod Pod) *PluginStatus
}

type FilterPlugin interface {
	Plugin
	Filter(state *CycleState, pod Pod, node NodeInfo) *PluginStatus
}

type PostFilterPlugin interface {
	Plugin
	PostFilter(state *CycleState, pod Pod, rejected map[string]*PluginStatus) *PluginStatus
}

type PreScorePlugin interface {
	Plugin
	PreScore(state *CycleState, pod Pod, feasible []NodeInfo) *PluginStatus
}

// StatefulScorePlugin can read data prepared by PreScore. The framework uses
// this method when a plugin implements both score interfaces.
type StatefulScorePlugin interface {
	Plugin
	ScoreWithState(state *CycleState, pod Pod, node NodeInfo) (int64, *PluginStatus)
}

// NormalizeScorePlugin can adjust a plugin's scores in place. Scores are in the
// same order as the feasible nodes passed to PreScore.
type NormalizeScorePlugin interface {
	Plugin
	NormalizeScore(state *CycleState, pod Pod, scores []int64) *PluginStatus
}

// LocatingPlugin selects and orders a subset of the current node snapshot.
type LocatingPlugin interface {
	Plugin
	Locating(state *CycleState, gang Gang, nodes []NodeInfo) ([]NodeInfo, *PluginStatus)
}

// GroupingPlugin forms candidate groups from the nodes returned by Locating.
type GroupingPlugin interface {
	Plugin
	Grouping(state *CycleState, gang Gang, nodes []NodeInfo) ([]NodeGroup, *PluginStatus)
}
