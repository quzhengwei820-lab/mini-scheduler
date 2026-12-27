package options

import (
	"fmt"

	serverconfig "mini-scheduler/godel-rescheduler/cmd/godel-rescheduler/app/config"
	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"

	"github.com/spf13/pflag"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type Options struct {
	ComponentConfig         config.GodelReschedulerConfiguration
	Kubeconfig, GPUResource string
	Demo                    bool
	DiagnosticsAddress      string
}

func NewOptions() *Options {
	c := config.Default()
	return &Options{ComponentConfig: c, GPUResource: string(c.GPUResource)}
}

func (o *Options) AddFlags(f *pflag.FlagSet) {
	c := &o.ComponentConfig
	f.BoolVar(&o.Demo, "demo", false, "run one offline dry-run with a fake Kubernetes client")
	f.StringVar(&o.DiagnosticsAddress, "diagnostics-address", "", "optional loopback IP:port for metrics and profiling")
	f.IntVar(&c.NodeParallelism, "node-parallelism", c.NodeParallelism, "maximum workers for snapshot and filter passes (0 adaptive, 1 serial)")
	f.StringVar(&o.Kubeconfig, "kubeconfig", "", "Kubernetes client config (default: in-cluster)")
	f.StringVar(&c.Namespace, "namespace", c.Namespace, "only move Pods in this namespace (required for eviction)")
	f.StringVar(&c.SchedulerName, "scheduler-name", c.SchedulerName, "only move Pods managed by this scheduler")
	f.StringVar(&o.GPUResource, "gpu-resource", o.GPUResource, "GPU extended resource name")
	f.BoolVar(&c.DryRun, "dry-run", c.DryRun, "only log proposals; disabling requires --once and --namespace")
	f.BoolVar(&c.Once, "once", c.Once, "run a single round after informer sync")
	f.StringVar(&c.Policy.Algorithm, "policy", c.Policy.Algorithm, "LoadBalance, TopologyBinPacking, GPUBinPacking or EGPUBinPacking")
	f.StringVar(&c.Policy.TopologyKey, "topology-key", c.Policy.TopologyKey, "network domain label for TopologyBinPacking")
	f.Int64Var(&c.Policy.GangCards, "gang-cards", c.Policy.GangCards, "GPUs per future Gang (zero drains a whole domain)")
	f.Int64Var(&c.Policy.GangPodCards, "gang-pod-cards", c.Policy.GangPodCards, "GPUs per member of the future Gang")
	f.IntVar(&c.Policy.EvictionWorkers, "eviction-workers", c.Policy.EvictionWorkers, "maximum concurrent ReplicaSet checks or Evictions across different owners (1..128)")
	f.IntVar(&c.Policy.MaxMovements, "max-movements", c.Policy.MaxMovements, "maximum number of Pods to move in a round")
	f.IntVar(&c.Policy.Threshold, "threshold", c.Policy.Threshold, "source CPU request percentage threshold (1-100)")
	f.DurationVar(&c.Policy.Period, "period", c.Policy.Period, "interval between dry-run rounds")
}

func (o *Options) Config() (serverconfig.Config, error) {
	c := o.ComponentConfig
	c.Policy.Detector = c.Policy.Algorithm
	c.GPUResource = v1.ResourceName(o.GPUResource)
	if o.Demo {
		if !c.DryRun || o.Kubeconfig != "" {
			return serverconfig.Config{}, fmt.Errorf("--demo is offline and requires dry-run without --kubeconfig")
		}
		c.Once = true
	}
	out := serverconfig.Config{ReschedulerConfig: c, DiagnosticsAddress: o.DiagnosticsAddress}
	if err := c.Validate(); err != nil {
		return out, err
	}
	if o.Demo {
		out.Client = fake.NewSimpleClientset(demo.Objects(c)...)
		return out, nil
	}
	var cfg *rest.Config
	var err error
	if o.Kubeconfig == "" {
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", o.Kubeconfig)
	}
	if err != nil {
		return out, fmt.Errorf("load Kubernetes client config: %w", err)
	}
	out.Client, err = kubernetes.NewForConfig(cfg)
	return out, err
}
