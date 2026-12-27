package registry

import (
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/plugins/balancesche"
	egpu "mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/plugins/egpu-bin-packing"
	gpu "mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/plugins/gpu-bin-packing"
	framework "mini-scheduler/godel/pkg/framework/api"
)

type Registry map[string]func(config.ReschedulerPolicy, api.ReschedulerFrameworkHandle) framework.Plugin

func NewInTreeRegistry() Registry {
	return Registry{
		gpu.Name: func(c config.ReschedulerPolicy, h api.ReschedulerFrameworkHandle) framework.Plugin {
			return &gpu.GPUBinPacking{Handle: h, MaxMovements: c.MaxMovements}
		},
		gpu.TopologyBinPackingName: func(c config.ReschedulerPolicy, h api.ReschedulerFrameworkHandle) framework.Plugin {
			return &gpu.TopologyBinPacking{Handle: h, TopologyKey: c.TopologyKey, GangCards: c.GangCards, GangPodCards: c.GangPodCards, MaxMovements: c.MaxMovements}
		},
		egpu.Name: func(c config.ReschedulerPolicy, h api.ReschedulerFrameworkHandle) framework.Plugin {
			return &egpu.EGPUBinPacking{Handle: h, MaxMovements: c.MaxMovements}
		},
		balancesche.Name: func(c config.ReschedulerPolicy, h api.ReschedulerFrameworkHandle) framework.Plugin {
			return &balancesche.LoadBalance{Threshold: c.Threshold, Handle: h}
		},
	}
}
