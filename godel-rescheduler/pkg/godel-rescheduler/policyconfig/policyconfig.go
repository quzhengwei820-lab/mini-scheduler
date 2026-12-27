package policyconfig

import (
	"fmt"
	"time"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime/registry"
)

type PolicyConfig struct {
	Detector        api.DetectorPlugin
	Algorithm       api.AlgorithmPlugin
	Period          time.Duration
	MaxMovements    int
	EvictionWorkers int
}

func NewReschedulerPolicy(c config.ReschedulerPolicy, r registry.Registry, h api.ReschedulerFrameworkHandle) (*PolicyConfig, error) {
	if r[c.Detector] == nil || r[c.Algorithm] == nil {
		return nil, fmt.Errorf("unregistered detector or algorithm (%q, %q)", c.Detector, c.Algorithm)
	}
	detector, ok := r[c.Detector](c, h).(api.DetectorPlugin)
	if !ok {
		return nil, fmt.Errorf("%q is not a detector", c.Detector)
	}
	algorithm, ok := r[c.Algorithm](c, h).(api.AlgorithmPlugin)
	if !ok {
		return nil, fmt.Errorf("%q is not an algorithm", c.Algorithm)
	}
	return &PolicyConfig{Detector: detector, Algorithm: algorithm, Period: c.Period, MaxMovements: c.MaxMovements, EvictionWorkers: c.EvictionWorkers}, nil
}
