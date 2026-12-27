// Package runtime adapts Godel's Pod scheduling framework to rescheduling snapshots.
package runtime

import (
	"fmt"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	framework "mini-scheduler/godel/pkg/framework/api"
	podscheduler "mini-scheduler/godel/pkg/godel-scheduler/core/pod_scheduler"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
)

type PodScheduler struct {
	scheduler *podscheduler.Scheduler
}

func NewPodScheduler() *PodScheduler {
	return &PodScheduler{scheduler: podscheduler.NewPodScheduler()}
}

func (s *PodScheduler) SetParallelism(workers int) { s.scheduler.SetParallelism(workers) }

func (s *PodScheduler) FindNodesThatFitPod(snapshot *cache.ReschedulingSnapshot, pod *v1.Pod, names []string) ([]string, error) {
	candidates := make([]framework.NodeInfo, 0, len(names))
	affinity := nodeaffinity.GetRequiredNodeAffinity(pod)
	for _, name := range names {
		info, ok := snapshot.Infos[name]
		if !ok {
			continue
		}
		if name == pod.Spec.NodeName {
			// A move inside a node consumes no additional CPU, memory or Pod slot.
			// Keep the source card occupied when evaluating other cards.
			r := snapshot.Requests[pod.UID]
			if !r.IsEGPU() {
				continue
			}
			info.Used = info.Used.Sub(r)
		}
		n := snapshot.Nodes[name]
		if match, err := affinity.Match(n); err == nil && match && podutil.ToleratesNode(pod, n) {
			candidates = append(candidates, info)
		}
	}
	// Refit snapshots are private to this round and have no generation for pruning.
	demand := framework.Pod{ID: string(pod.UID), Requests: snapshot.Requests[pod.UID]}
	cycle, status := s.scheduler.Prepare(demand, candidates, nil, &framework.Stats{}, false)
	if status != nil && status.Code == framework.PluginError {
		return nil, fmt.Errorf("%s: %s", status.Plugin, status.Reason)
	}
	fit := make([]string, 0, len(cycle.Nodes))
	for _, info := range cycle.Nodes {
		fit = append(fit, info.Node.Name)
	}
	return fit, nil
}
