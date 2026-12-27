// Package demo builds the offline policy examples used by the CLI and tests.
package demo

import (
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"

	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

func Objects(c config.GodelReschedulerConfiguration) []runtime.Object {
	ns := c.Namespace
	if ns == "" {
		ns = "default"
	}
	node := func(name string) *v1.Node {
		return &v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)},
			Status: v1.NodeStatus{
				Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
				Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4"), v1.ResourceMemory: resource.MustParse("8Gi"), v1.ResourcePods: resource.MustParse("20")},
			},
		}
	}
	pod := func(name, cpu string) *v1.Pod {
		return &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(name), ResourceVersion: "1"},
			Spec: v1.PodSpec{NodeName: "node-a", SchedulerName: v1.DefaultSchedulerName, Containers: []v1.Container{{
				Name: "work", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse(cpu)}},
			}}},
			Status: v1.PodStatus{Phase: v1.PodRunning, Conditions: []v1.PodCondition{{Type: v1.PodReady, Status: v1.ConditionTrue}}},
		}
	}
	movable := pod("worker", "1")
	movable.Spec.SchedulerName = c.SchedulerName
	movable.Labels = map[string]string{rescheduler.RescheduleLabel: "true"}
	controller := true
	movable.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", APIVersion: "apps/v1", Name: "workers", UID: "rs", Controller: &controller}}
	a, b := node("node-a"), node("node-b")
	packed := pod("background", "1")
	packed.Spec.NodeName = b.Name
	a.Labels = map[string]string{c.Policy.TopologyKey: "leaf-1"}
	b.Labels = map[string]string{c.Policy.TopologyKey: "leaf-2"}
	switch c.Policy.Algorithm {
	case "GPUBinPacking", "TopologyBinPacking":
		a.Status.Allocatable[c.GPUResource] = resource.MustParse("8")
		b.Status.Allocatable[c.GPUResource] = resource.MustParse("8")
		packed.Spec.Containers[0].Resources.Requests[c.GPUResource] = resource.MustParse("6")
		if c.Policy.Algorithm == "GPUBinPacking" {
			movable.Spec.Containers[0].Resources.Requests[c.GPUResource] = resource.MustParse("2")
			return []runtime.Object{a, b, packed, movable}
		}
		// Two separate sources must be drained before leaf-1 is empty.
		movable.Spec.Containers[0].Resources.Requests[c.GPUResource] = resource.MustParse("1")
		sibling := a.DeepCopy()
		sibling.Name, sibling.UID = "node-c", "node-c"
		second := movable.DeepCopy()
		second.Name, second.UID, second.Spec.NodeName = "worker-2", "worker-2", sibling.Name
		return []runtime.Object{a, b, packed, movable, sibling, second}
	case "EGPUBinPacking":
		for _, n := range []*v1.Node{a, b} {
			n.Status.Allocatable[podutil.ResourceMilliGPU] = resource.MustParse("1000")
			n.Status.Allocatable[podutil.ResourceGPUMemory] = resource.MustParse("80")
			n.Annotations = map[string]string{podutil.EGPUCardsAnnotation: `{"0":{"milliGPU":1000,"gpuMemory":80}}`}
		}
		for _, p := range []*v1.Pod{movable, packed} {
			compute, memory := "250", "20"
			if p == packed {
				compute, memory = "750", "60"
			}
			p.Annotations = map[string]string{podutil.EGPUCardAnnotation: "0"}
			r := p.Spec.Containers[0].Resources.Requests
			r[podutil.ResourceMilliGPU] = resource.MustParse(compute)
			r[podutil.ResourceGPUMemory] = resource.MustParse(memory)
		}
		return []runtime.Object{a, b, packed, movable}
	default:
		return []runtime.Object{a, b, pod("background", "3"), movable}
	}
}
