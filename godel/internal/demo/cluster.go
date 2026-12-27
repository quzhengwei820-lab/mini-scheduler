// Package demo runs one deterministic offline cycle with a fake Binding sink.
package demo

import (
	"context"
	"fmt"
	"time"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/godel-aio"
	"mini-scheduler/godel/pkg/godel-scheduler/apis/config"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/typed/core/v1/fake"
	clienttesting "k8s.io/client-go/testing"
)

func Run(ctx context.Context, c config.GodelSchedulerConfiguration) error {
	view := common.Snapshot{Now: time.Now(), Changed: true}
	node := func(name, domain string, alloc v1.ResourceList) *v1.Node {
		alloc[v1.ResourcePods] = resource.MustParse("10")
		n := &v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)},
			Status: v1.NodeStatus{
				Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
				Allocatable: alloc,
			},
		}
		if c.TopologyKey != "" {
			n.Labels = map[string]string{c.TopologyKey: domain}
		}
		view.Nodes = append(view.Nodes, n)
		return n
	}
	pod := func(name, host string, req v1.ResourceList) *v1.Pod {
		p := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "demo", Name: name, UID: types.UID(name), ResourceVersion: "1"},
			Spec: v1.PodSpec{SchedulerName: c.SchedulerName, NodeName: host, Containers: []v1.Container{{
				Name: "work", Resources: v1.ResourceRequirements{Requests: req},
			}}},
		}
		view.Pods = append(view.Pods, p)
		return p
	}
	gpu := func(n string) v1.ResourceList {
		return v1.ResourceList{c.GPUResource: resource.MustParse(n)}
	}
	// node-0 has one free GPU, but its domain has nine. The two members
	// together can fill leaf-1 while leaving all of leaf-2's free cards intact.
	node("node-0", "leaf-2", gpu("8"))
	node("node-d", "leaf-2", gpu("8"))
	pod("occupied", "node-0", gpu("7"))
	for _, name := range []string{"a", "b"} {
		node("node-"+name, "leaf-1", gpu("1"))
		worker := pod("worker-"+name, "", gpu("1"))
		worker.Annotations = map[string]string{queue.GangAnnotation: "train", queue.MinMemberAnnotation: "2"}
	}
	fraction := func(milli, memory string) v1.ResourceList {
		return v1.ResourceList{podutil.ResourceMilliGPU: resource.MustParse(milli), podutil.ResourceGPUMemory: resource.MustParse(memory)}
	}
	shared := node("node-e", "leaf-3", fraction("2000", "160"))
	shared.Annotations = map[string]string{podutil.EGPUCardsAnnotation: `{"0":{"milliGPU":1000,"gpuMemory":80},"1":{"milliGPU":1000,"gpuMemory":80}}`}
	pod("inference", shared.Name, fraction("750", "60")).Annotations = map[string]string{podutil.EGPUCardAnnotation: "1"}
	pod("small", "", fraction("250", "20"))

	client := &fake.FakeCoreV1{Fake: &clienttesting.Fake{}}
	pipeline := aio.NewWithConfig(client, c)
	retry, err := pipeline.Reconcile(ctx, view)
	if err != nil {
		return err
	}
	if retry || len(client.Actions()) != 3 {
		return fmt.Errorf("expected both Gang members and the fractional GPU Pod to bind")
	}
	for _, action := range client.Actions() {
		if action.GetSubresource() != "binding" {
			return fmt.Errorf("unexpected demo action %s", action.GetSubresource())
		}
	}
	return nil
}
