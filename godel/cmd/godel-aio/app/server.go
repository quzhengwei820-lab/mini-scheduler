package app

import (
	"context"

	"mini-scheduler/godel/cmd/godel-scheduler/app/config"
	"mini-scheduler/godel/cmd/godel-scheduler/app/options"
	"mini-scheduler/godel/internal/demo"
	"mini-scheduler/godel/pkg/godel-aio"

	"github.com/spf13/cobra"
)

func NewAIOCommand() *cobra.Command {
	return options.NewCommand("godel-aio", "Run Dispatcher, Scheduler and Binder in one process", Run)
}

func Run(ctx context.Context, cc config.CompletedConfig) error {
	if cc.Demo {
		return demo.Run(ctx, cc.GodelSchedulerConfiguration)
	}
	pipeline := aio.NewWithConfig(cc.Client.CoreV1(), cc.GodelSchedulerConfiguration)
	return pipeline.Run(ctx, cc.InformerFactory)
}
