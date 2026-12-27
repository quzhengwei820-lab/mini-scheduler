// Package config contains the fields shared by the single-workflow components.
package config

import (
	"fmt"
	"strings"

	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

type GodelSchedulerConfiguration struct {
	SchedulerName    string
	GPUResource      v1.ResourceName
	EnablePreemption bool
	TopologyKey      string
	GPUShapePacking  bool
	BindWorkers      int
	PatchWorkers     int
	NodeParallelism  int
}

func Default() GodelSchedulerConfiguration {
	return GodelSchedulerConfiguration{
		SchedulerName: "mini-scheduler", GPUResource: "nvidia.com/gpu",
		TopologyKey: "mini-scheduler.io/network-domain", GPUShapePacking: true,
		BindWorkers: 16, PatchWorkers: 8,
	}
}

func (c GodelSchedulerConfiguration) Validate() error {
	if c.BindWorkers < 1 || c.BindWorkers > 128 || c.PatchWorkers < 1 || c.PatchWorkers > 128 || c.NodeParallelism < 0 || c.NodeParallelism > 128 {
		return fmt.Errorf("bind-workers and patch-workers must be 1..128 and node-parallelism must be 0..128")
	}
	if len(validation.IsDNS1123Subdomain(c.SchedulerName)) != 0 || c.SchedulerName == v1.DefaultSchedulerName {
		return fmt.Errorf("scheduler-name must be a DNS subdomain distinct from default-scheduler")
	}
	if c.TopologyKey != "" && len(validation.IsQualifiedName(c.TopologyKey)) > 0 {
		return fmt.Errorf("invalid topology-key %q", c.TopologyKey)
	}
	if c.GPUResource == podutil.ResourceGPUMemory || c.GPUResource == podutil.ResourceMilliGPU {
		return fmt.Errorf("gpu-resource cannot alias an eGPU resource")
	}
	gpu := string(c.GPUResource)
	domain, _, qualified := strings.Cut(gpu, "/")
	if !qualified || len(validation.IsQualifiedName(gpu)) != 0 || domain == "kubernetes.io" {
		return fmt.Errorf("gpu-resource must be a qualified extended resource name")
	}
	return nil
}
