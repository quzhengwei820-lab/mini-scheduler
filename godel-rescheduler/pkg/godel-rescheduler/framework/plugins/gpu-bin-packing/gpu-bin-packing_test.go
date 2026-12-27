package gpubinpacking

import (
	"testing"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const gpu v1.ResourceName = "nvidia.com/gpu"

func node(name, rack string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"rack": rack}},
		Status: v1.NodeStatus{
			Conditions:  []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
			Allocatable: v1.ResourceList{gpu: resource.MustParse("8"), v1.ResourcePods: resource.MustParse("32")},
		},
	}
}

func pod(name, host, cards string, movable bool) *v1.Pod {
	p := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: name, UID: types.UID(name)},
		Spec: v1.PodSpec{NodeName: host, Containers: []v1.Container{{Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{gpu: resource.MustParse(cards)},
		}}}},
	}
	if movable {
		p.Labels = map[string]string{"movable": "true"}
	}
	return p
}

func snapshot(objects ...any) *cache.ReschedulingSnapshot {
	store := cache.New(gpu)
	for _, obj := range objects {
		store.Upsert(obj)
	}
	return store.UpdateSnapshot()
}

type testHandle struct{ *runtime.PodScheduler }

func (testHandle) CheckMovementItem(p *v1.Pod) bool { return p.Labels["movable"] == "true" }

type planner interface {
	api.DetectorPlugin
	api.AlgorithmPlugin
}

func plan(t *testing.T, p planner, s *cache.ReschedulingSnapshot) []api.PodMovement {
	t.Helper()
	detected, err := p.Detect(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	moves, err := p.Reschedule(t.Context(), s, detected)
	if err != nil {
		t.Fatal(err)
	}
	return moves
}

func TestGPUBinPacking(t *testing.T) {
	b := &GPUBinPacking{Handle: testHandle{runtime.NewPodScheduler()}, MaxMovements: 2}
	a, busy := node("a", "a"), node("busy", "b")
	load := pod("load", "busy", "6", false)
	task := pod("task", "a", "2", true)
	s := snapshot(a, busy, load, task, node("empty", "c"), node("other", "b"), pod("other-load", "other", "4", false))
	moves := plan(t, b, s)
	if len(moves) != 1 || moves[0].PreviousNode != "a" || moves[0].TargetNode != "busy" {
		t.Fatalf("expected best-fitting occupied target: %+v", moves)
	}
	if s.Infos["a"].Used.GPU != 2 || s.Infos["busy"].Used.GPU != 6 || task.Spec.NodeName != "a" {
		t.Fatal("simulation mutated input snapshot")
	}
	for name, mutate := range map[string]func(*v1.Node, *v1.Node, *v1.Pod){
		"missing GPU load": func(_, to *v1.Node, _ *v1.Pod) { to.Name = "empty" },
		"nodeLevel":        func(_, to *v1.Node, _ *v1.Pod) { to.Labels["nodeLevel"] = "remote" },
		"accelerator":      func(_, to *v1.Node, _ *v1.Pod) { to.Labels["accelerator"] = "different" },
		"selector":         func(_, _ *v1.Node, p *v1.Pod) { p.Spec.NodeSelector = map[string]string{"rack": "a"} },
		"eGPU": func(_, to *v1.Node, _ *v1.Pod) {
			to.Status.Allocatable[podutil.ResourceMilliGPU] = resource.MustParse("1000")
		},
		"tainted source": func(n, _ *v1.Node, _ *v1.Pod) {
			n.Spec.Taints = []v1.Taint{{Key: "dedicated", Effect: v1.TaintEffectNoSchedule}}
		},
		"tainted target": func(_, n *v1.Node, _ *v1.Pod) {
			n.Spec.Taints = []v1.Taint{{Key: "dedicated", Effect: v1.TaintEffectNoExecute}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			from, to, p := a.DeepCopy(), busy.DeepCopy(), task.DeepCopy()
			mutate(from, to, p)
			if got := plan(t, b, snapshot(from, to, p, load)); len(got) != 0 {
				t.Fatalf("unexpected move %+v", got)
			}
		})
	}
}
