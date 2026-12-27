package app

import (
	"context"

	"mini-scheduler/godel-rescheduler/cmd/godel-rescheduler/app/config"
	"mini-scheduler/godel-rescheduler/cmd/godel-rescheduler/app/options"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel/pkg/metrics"

	"github.com/spf13/cobra"
)

func NewGodelReschedulerCmd() *cobra.Command {
	opts := options.NewOptions()
	cmd := &cobra.Command{
		Use: "godel-rescheduler", Short: "Plan CPU balancing or topology, GPU and eGPU compaction for opted-in ReplicaSet Pods",
		Args: cobra.NoArgs, SilenceUsage: true, SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error { return runCommand(cmd.Context(), opts) },
	}
	opts.AddFlags(cmd.Flags())
	return cmd
}

func runCommand(ctx context.Context, opts *options.Options) error {
	c, err := opts.Config()
	if err != nil {
		return err
	}
	return Run(ctx, c.Complete())
}

func Run(ctx context.Context, cc config.CompletedConfig) error {
	rs, err := rescheduler.New(cc.Client, cc.InformerFactory, cc.ReschedulerConfig)
	if err != nil {
		return err
	}
	stop, err := metrics.Start(ctx, cc.DiagnosticsAddress)
	if err != nil {
		return err
	}
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cc.InformerFactory.Shutdown()
	defer cancel()
	cc.InformerFactory.Start(ctx.Done())
	// Rescheduler.Run waits for both event handlers to finish their initial list.
	return rs.Run(ctx)
}
