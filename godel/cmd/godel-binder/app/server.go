package app

import (
	"context"

	"mini-scheduler/godel/cmd/godel-scheduler/app/config"
	"mini-scheduler/godel/cmd/godel-scheduler/app/options"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/godel-binder"

	"github.com/spf13/cobra"
)

func NewGodelBinderCmd() *cobra.Command {
	return options.NewCommand("godel-binder", "Validate assumed units and submit Pod bindings", Run)
}

func Run(ctx context.Context, cc config.CompletedConfig) error {
	comm := communicator.NewAPIServerCommunicator(cc.Client.CoreV1())
	bind := binder.New(comm, cc.SchedulerName, cc.GPUResource)
	bind.SetWorkers(cc.BindWorkers)
	return bind.Run(ctx, cc.InformerFactory)
}
