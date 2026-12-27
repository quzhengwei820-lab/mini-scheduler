package pod

import (
	"fmt"

	"mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
	resources "k8s.io/component-helpers/resource"
	scheduling "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/klog/v2"
)

const mebibyte = 1 << 20

func PodRequests(pod *v1.Pod, gpu v1.ResourceName) (api.Resources, v1.ResourceList) {
	bound := pod.Spec.NodeName != ""
	requests := resources.PodRequests(pod, resources.PodResourcesOptions{
		UseStatusResources: bound,
		InPlacePodLevelResourcesVerticalScalingEnabled: bound,
	})
	effective := ResourceValues(requests, gpu)
	// Round requests up and capacity down to keep the core's MiB units safe.
	memory := requests.Memory().Value()
	if memory%mebibyte > 0 {
		effective.MemoryMiB++
	}
	effective.PodSlots = 1
	return effective, requests
}

func ResourceValues(list v1.ResourceList, gpu v1.ResourceName) api.Resources {
	gpus, milli, memory := list[gpu], list[ResourceMilliGPU], list[ResourceGPUMemory]
	return api.Resources{
		MilliCPU:  list.Cpu().MilliValue(),
		MemoryMiB: list.Memory().Value() / mebibyte,
		GPU:       gpus.Value(),
		MilliGPU:  milli.Value(), GPUMemory: memory.Value(),
		PodSlots: list.Pods().Value(),
	}
}

func UnsupportedPod(pod *v1.Pod, requests v1.ResourceList, gpu v1.ResourceName) error {
	r := ResourceValues(requests, gpu)
	if r.IsEGPU() && (r.GPU > 0 || r.MilliGPU <= 0 || r.MilliGPU > 1000 || r.GPUMemory <= 0) {
		return fmt.Errorf("eGPU needs 1..1000 milliGPU and positive GPU memory on one card, without a whole GPU request")
	}
	for name, quantity := range requests {
		if quantity.Sign() > 0 && name != v1.ResourceCPU && name != v1.ResourceMemory && name != gpu && name != ResourceMilliGPU && name != ResourceGPUMemory {
			return fmt.Errorf("resource request %q is unsupported", name)
		}
	}
	if len(pod.Spec.ResourceClaims) > 0 {
		return fmt.Errorf("dynamic resource claims are unsupported")
	}
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil || volume.Ephemeral != nil || volume.CSI != nil {
			return fmt.Errorf("volume %q requires unsupported storage scheduling", volume.Name)
		}
	}
	if affinity := pod.Spec.Affinity; affinity != nil {
		if affinity.PodAffinity != nil && len(affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 ||
			affinity.PodAntiAffinity != nil && len(affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
			return fmt.Errorf("required inter-Pod affinity is unsupported")
		}
	}
	for _, constraint := range pod.Spec.TopologySpreadConstraints {
		if constraint.WhenUnsatisfiable == v1.DoNotSchedule {
			return fmt.Errorf("required topology spread is unsupported")
		}
	}
	for _, containers := range [][]v1.Container{pod.Spec.Containers, pod.Spec.InitContainers} {
		for _, container := range containers {
			for _, port := range container.Ports {
				if port.HostPort != 0 {
					return fmt.Errorf("host ports are unsupported")
				}
			}
		}
	}
	return nil
}

func Active(pod *v1.Pod) bool {
	return pod.Status.Phase != v1.PodSucceeded && pod.Status.Phase != v1.PodFailed
}

func NodeReady(node *v1.Node) bool {
	if node.Spec.Unschedulable || node.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == v1.NodeReady {
			return condition.Status == v1.ConditionTrue
		}
	}
	return false
}

func ToleratesNode(pod *v1.Pod, node *v1.Node) bool {
	_, untolerated := scheduling.FindMatchingUntoleratedTaint(klog.Background(), node.Spec.Taints, pod.Spec.Tolerations, func(taint *v1.Taint) bool {
		return taint.Effect == v1.TaintEffectNoSchedule || taint.Effect == v1.TaintEffectNoExecute
	}, false)
	return !untolerated
}
