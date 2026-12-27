package app

import (
	"context"

	"mini-scheduler/godel/cmd/godel-scheduler/app/config"
	"mini-scheduler/godel/cmd/godel-scheduler/app/options"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/godel-scheduler"

	"github.com/spf13/cobra"
)

func NewGodelSchedulerCmd() *cobra.Command {
	return options.NewCommand("godel-scheduler", "Plan dispatched units and publish assumptions for Binder", Run)
}

func Run(ctx context.Context, cc config.CompletedConfig) error {
	client := cc.Client.CoreV1()
	comm := communicator.NewParallelAPIServerCommunicator(cc.PatchWorkers, client)
	sched := scheduler.NewWithConfig(comm, cc.GodelSchedulerConfiguration)
	return sched.Run(ctx, cc.InformerFactory)
}
