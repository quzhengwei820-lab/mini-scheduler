// Package config describes the policies supported by the mini rescheduler.
package config

import (
	"fmt"
	"time"

	schedulerconfig "mini-scheduler/godel/pkg/godel-scheduler/apis/config"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

type GodelReschedulerConfiguration struct {
	SchedulerName   string
	NodeParallelism int
	GPUResource     v1.ResourceName
	Namespace       string
	DryRun, Once    bool
	Policy          ReschedulerPolicy
}

type ReschedulerPolicy struct {
	Detector, Algorithm     string
	Threshold               int // CPU requests as a percentage of allocatable CPU.
	Period                  time.Duration
	TopologyKey             string
	GangCards, GangPodCards int64
	MaxMovements            int
	EvictionWorkers         int
}

func Default() GodelReschedulerConfiguration {
	sched := schedulerconfig.Default()
	return GodelReschedulerConfiguration{
		SchedulerName: sched.SchedulerName, GPUResource: sched.GPUResource, DryRun: true,
		Policy: ReschedulerPolicy{Detector: "LoadBalance", Algorithm: "LoadBalance", Threshold: 80, Period: time.Minute, TopologyKey: sched.TopologyKey, GangPodCards: 1, MaxMovements: 8, EvictionWorkers: 1},
	}
}

func (c GodelReschedulerConfiguration) Validate() error {
	sched := schedulerconfig.Default()
	sched.SchedulerName, sched.GPUResource, sched.NodeParallelism = c.SchedulerName, c.GPUResource, c.NodeParallelism
	switch {
	case !c.DryRun && (!c.Once || c.Namespace == ""):
		// No Movement CRD exists to suppress repeated evictions of a replacement.
		return fmt.Errorf("eviction requires --once and an explicit --namespace")
	case c.Namespace != "" && len(validation.IsDNS1123Label(c.Namespace)) != 0:
		return fmt.Errorf("invalid namespace %q", c.Namespace)
	case c.Policy.Detector != c.Policy.Algorithm:
		return fmt.Errorf("detector and algorithm must use the same policy")
	case c.Policy.EvictionWorkers < 1 || c.Policy.EvictionWorkers > 128:
		return fmt.Errorf("eviction-workers must be between 1 and 128")
	case c.Policy.MaxMovements <= 0:
		return fmt.Errorf("max-movements must be positive")
	case c.Policy.GangPodCards < 1 || c.Policy.GangCards < 0 || c.Policy.GangCards%c.Policy.GangPodCards != 0:
		return fmt.Errorf("gang-cards must be a non-negative multiple of positive gang-pod-cards")
	case c.Policy.GangCards > 0 && c.Policy.Algorithm != "TopologyBinPacking":
		return fmt.Errorf("gang-cards requires TopologyBinPacking")
	case c.Policy.Algorithm == "TopologyBinPacking" && len(validation.IsQualifiedName(c.Policy.TopologyKey)) > 0:
		return fmt.Errorf("invalid topology-key")
	case c.Policy.Period <= 0:
		return fmt.Errorf("period must be positive")
	case c.Policy.Threshold < 1 || c.Policy.Threshold > 100:
		return fmt.Errorf("threshold must be between 1 and 100")
	}
	return sched.Validate()
}
