// Package scheduler schedules dispatched units and hands assumptions to Binder.
package scheduler

import (
	"context"
	"time"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/apis/config"
	unitscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/unit_scheduler"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpubinpacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/gpushapepacking"
	"mini-scheduler/godel/pkg/godel-scheduler/framework/plugins/networktopologydomain"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	"mini-scheduler/godel/pkg/metrics"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
)

type Scheduler struct {
	comm    communicator.Communicator
	name    string
	gpu     v1.ResourceName
	dataSet *ScheduleDataSet
}

func New(comm communicator.Communicator, name string, gpu v1.ResourceName, preemption bool, plugins ...api.Plugin) *Scheduler {
	c := config.Default()
	c.SchedulerName, c.GPUResource, c.EnablePreemption = name, gpu, preemption
	return NewWithConfig(comm, c, plugins...)
}

func NewWithConfig(comm communicator.Communicator, c config.GodelSchedulerConfiguration, plugins ...api.Plugin) *Scheduler {
	s := &Scheduler{comm: comm, name: c.SchedulerName, gpu: c.GPUResource}
	if c.TopologyKey != "" {
		plugins = append(plugins, networktopologydomain.NetworkTopologyDomain{})
	}
	if c.GPUShapePacking {
		plugins = append(plugins, gpushapepacking.GPUShapePacking{})
	}
	s.dataSet = s.createDataSet(c.EnablePreemption, plugins)
	s.dataSet.topologyKey = c.TopologyKey
	s.dataSet.engine.SetParallelism(c.NodeParallelism)
	return s
}

// The mini version has one default workflow. All Pod and unit plugins share
// this workflow's queue, generation cache and snapshot.
func (s *Scheduler) createDataSet(preemption bool, plugins []api.Plugin) *ScheduleDataSet {
	return &ScheduleDataSet{
		queue:            queue.NewSchedulingQueue(),
		observed:         newPodIndex(),
		engine:           unitscheduler.NewUnitScheduler(append([]api.Plugin{gpubinpacking.GPUBinPacking{}}, plugins...)...),
		nodes:            make(map[string]api.Node),
		comm:             s.comm,
		name:             s.name,
		gpu:              s.gpu,
		enablePreemption: preemption,
		evictions:        make(map[types.UID]eviction),
	}
}

func (s *Scheduler) Run(ctx context.Context, factory informers.SharedInformerFactory) error {
	return common.Run(ctx, factory, s.Reconcile, s.Due)
}

func (s *Scheduler) Due(now time.Time) bool { return s.dataSet.queue.Due(now) }

func (s *Scheduler) Reconcile(ctx context.Context, view common.Snapshot) (bool, error) {
	defer metrics.Track("schedule")()
	view.Pods = s.comm.Observe(view.Pods)
	if view.Changed {
		s.dataSet.queue.Activate(view.Now)
	}
	return s.dataSet.Run(ctx, view)
}
