// Package options shares flags and Kubernetes client setup across the four commands.
package options

import (
	"context"
	"fmt"
	"log/slog"
	"math"

	serverconfig "mini-scheduler/godel/cmd/godel-scheduler/app/config"
	"mini-scheduler/godel/pkg/godel-scheduler/apis/config"
	"mini-scheduler/godel/pkg/metrics"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type Options struct {
	ComponentConfig         config.GodelSchedulerConfiguration
	Kubeconfig, GPUResource string
	Demo, Debug             bool
	DiagnosticsAddress      string
	KubeAPIQPS              float32
	KubeAPIBurst            int
	flags                   *pflag.FlagSet
}

func NewOptions() *Options {
	c := config.Default()
	return &Options{ComponentConfig: c, GPUResource: string(c.GPUResource)}
}

func (o *Options) AddFlags(f *pflag.FlagSet, component string) {
	c := &o.ComponentConfig
	o.flags = f
	f.Float32Var(&o.KubeAPIQPS, "kube-api-qps", o.KubeAPIQPS, "positive requests per second to the Kubernetes API (set with --kube-api-burst, otherwise client-go defaults)")
	f.IntVar(&o.KubeAPIBurst, "kube-api-burst", o.KubeAPIBurst, "positive Kubernetes API burst size (set with --kube-api-qps, otherwise client-go defaults)")
	f.StringVar(&o.Kubeconfig, "kubeconfig", "", "kubeconfig file (default: in-cluster ServiceAccount)")
	f.StringVar(&c.SchedulerName, "scheduler-name", c.SchedulerName, "managed spec.schedulerName")
	f.BoolVar(&o.Debug, "debug", false, "log scheduling decisions")
	f.StringVar(&o.DiagnosticsAddress, "diagnostics-address", "", "loopback host:port to serve /metrics and /debug/pprof/ (disabled by default)")
	if component == "godel-aio" || component == "godel-binder" {
		f.IntVar(&c.BindWorkers, "bind-workers", c.BindWorkers, "maximum concurrent Binding requests (1..128)")
	}
	if component == "godel-dispatcher" || component == "godel-scheduler" {
		f.IntVar(&c.PatchWorkers, "patch-workers", c.PatchWorkers, "maximum concurrent Pod handoff patches (1..128)")
	}
	if component != "godel-dispatcher" {
		f.StringVar(&o.GPUResource, "gpu-resource", o.GPUResource, "extended GPU resource name")
	}
	if component == "godel-scheduler" || component == "godel-aio" {
		f.IntVar(&c.NodeParallelism, "node-parallelism", c.NodeParallelism, "node Filter/Score parallelism (0 automatic, 1 serial, up to 128)")
		f.StringVar(&c.TopologyKey, "topology-key", c.TopologyKey, "pack into the least-free network domain by node label (empty disables)")
		f.BoolVar(&c.GPUShapePacking, "gpu-shape-packing", c.GPUShapePacking, "preserve power-of-two whole-GPU capacity")
		f.BoolVar(&c.EnablePreemption, "enable-preemption", false, "allow preemption of lower-priority managed Pods via Eviction")
	}
	if component == "godel-aio" {
		f.BoolVar(&o.Demo, "demo", false, "run one offline Gang scheduling cycle with a fake client")
	}
}

func (o *Options) Config() (serverconfig.Config, error) {
	c := serverconfig.Config{GodelSchedulerConfiguration: o.ComponentConfig, Demo: o.Demo}
	c.GPUResource = v1.ResourceName(o.GPUResource)
	if err := c.Validate(); err != nil {
		return c, err
	}
	// An explicitly supplied zero is invalid. Omitted flags leave the REST
	// config untouched, preserving client-go's default limiter.
	configureRate := o.KubeAPIQPS != 0 || o.KubeAPIBurst != 0 ||
		o.flags != nil && (o.flags.Changed("kube-api-qps") || o.flags.Changed("kube-api-burst"))
	if configureRate && (!(o.KubeAPIQPS > 0) || math.IsInf(float64(o.KubeAPIQPS), 0) || o.KubeAPIBurst <= 0) {
		return c, fmt.Errorf("--kube-api-qps and --kube-api-burst must be set together to positive finite values")
	}
	if o.Demo {
		if o.Kubeconfig != "" {
			return c, fmt.Errorf("--demo is offline and cannot use --kubeconfig")
		}
		return c, nil
	}
	var cfg *rest.Config
	var err error
	if o.Kubeconfig == "" {
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", o.Kubeconfig)
	}
	if err != nil {
		return c, fmt.Errorf("load Kubernetes client config: %w", err)
	}
	if configureRate {
		cfg.QPS, cfg.Burst = o.KubeAPIQPS, o.KubeAPIBurst
	}
	c.Client, err = kubernetes.NewForConfig(cfg)
	return c, err
}

type RunFunc func(context.Context, serverconfig.CompletedConfig) error

func NewCommand(name, description string, run RunFunc) *cobra.Command {
	opts := NewOptions()
	cmd := &cobra.Command{Use: name, Short: description, Args: cobra.NoArgs, SilenceUsage: true, SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error { return runCommand(cmd.Context(), opts, run) }}
	opts.AddFlags(cmd.Flags(), name)
	return cmd
}

func runCommand(ctx context.Context, o *Options, run RunFunc) error {
	if o.Debug {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}
	cfg, err := o.Config()
	if err != nil {
		return err
	}
	stop, err := metrics.Start(ctx, o.DiagnosticsAddress)
	if err != nil {
		return err
	}
	defer stop()
	return run(ctx, cfg.Complete())
}
