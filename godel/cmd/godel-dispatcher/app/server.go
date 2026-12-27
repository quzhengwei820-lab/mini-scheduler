package app

import (
	"context"

	"mini-scheduler/godel/cmd/godel-scheduler/app/config"
	"mini-scheduler/godel/cmd/godel-scheduler/app/options"
	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/godel-dispatcher"

	"github.com/spf13/cobra"
)

func NewDispatcherCommand() *cobra.Command {
	return options.NewCommand("godel-dispatcher", "Dispatch pending Pods to the configured scheduler", Run)
}

func Run(ctx context.Context, cc config.CompletedConfig) error {
	comm := communicator.NewParallelAPIServerCommunicator(cc.PatchWorkers, cc.Client.CoreV1())
	disp := dispatcher.New(comm, cc.SchedulerName)
	return common.Run(ctx, cc.InformerFactory, func(ctx context.Context, v common.Snapshot) (bool, error) {
		return false, disp.Dispatch(ctx, comm.Observe(v.Pods))
	}, nil)
}
