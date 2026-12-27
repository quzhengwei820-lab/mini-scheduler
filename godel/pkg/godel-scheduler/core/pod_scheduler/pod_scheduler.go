// Package podscheduler executes the per-Pod scheduling and preemption plugins.
package podscheduler

import (
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/egpubinpacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/noderesourcesfit"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/preemption-plugins/priority"
	frameworkruntime "mini-scheduler/godel/pkg/godel-scheduler/framework/runtime"
)

type Scheduler struct {
	framework  *frameworkruntime.Framework
	preemption *frameworkruntime.PreemptionFramework
	prune      pruningCache
}

func NewPodScheduler(plugins ...api.Plugin) *Scheduler {
	configured := append([]api.Plugin{noderesourcesfit.NodeResourcesFit{}, egpubinpacking.EGPUBinPacking{}}, plugins...)
	preemption := append([]api.Plugin{priority.LowerPriority{}, priority.ReprieveHigherPriority{}}, plugins...)
	return &Scheduler{
		framework:  frameworkruntime.New(configured...),
		preemption: frameworkruntime.NewPreemptionFramework(preemption...),
		prune:      make(pruningCache),
	}
}

func (s *Scheduler) ForgetNode(name string) { delete(s.prune, name) }

type Cycle struct {
	Pod        api.Pod
	Nodes      []*api.NodeInfo
	state      *api.CycleState
	hasDomains bool
	snapshot   []api.NodeInfo // Includes siblings excluded from this Pod's feasible nodes.
}

// SetParallelism configures the upper bound for node filtering and scoring.
// Zero selects an adaptive limit, one runs serially.
func (s *Scheduler) SetParallelism(n int) { s.framework.SetParallelism(n) }
