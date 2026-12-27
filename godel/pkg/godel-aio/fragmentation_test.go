package aio

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Exercise the full in-memory handoff and inspect the serialized Binding.
func checkBindings(t *testing.T, nodes ...*v1.Node) func([]*v1.Pod, ...string) {
	t.Helper()
	var bindings []string
	f := bindingFixture(t, func(b v1.Binding) int {
		target := b.Target.Name
		if card := b.Annotations[podutil.EGPUCardAnnotation]; card != "" {
			target += "/" + card
		}
		bindings = append(bindings, b.Name+"="+target)
		return http.StatusCreated
	})
	now := time.Unix(100, 0)
	f.now = func() time.Time { return now }
	return func(pods []*v1.Pod, want ...string) {
		t.Helper()
		_, err := f.reconcile(t.Context(), pods, nodes)
		if err != nil || !slices.Equal(bindings, want) {
			t.Fatalf("bindings=%v err=%v, want %v", bindings, err, want)
		}
		now = now.Add(10 * time.Second)
	}
}

func gangPair(a, b *v1.Pod) {
	for _, p := range []*v1.Pod{a, b} {
		p.Annotations = map[string]string{queue.GangAnnotation: "train", queue.MinMemberAnnotation: "2"}
	}
}

func TestTopologyPacksGangIntoSmallerDomain(t *testing.T) {
	a, b, c := testNode("a", "8"), testNode("b", "8"), testNode("c", "8")
	for _, n := range []*v1.Node{a, b} {
		n.Labels = map[string]string{"mini-scheduler.io/network-domain": "rack-1"}
	}
	c.Labels = map[string]string{"mini-scheduler.io/network-domain": "rack-2"}
	occupied := func(node, count string) *v1.Pod {
		p := testPod("busy-" + node)
		p.Spec.NodeName, p.Spec.SchedulerName = node, v1.DefaultSchedulerName
		p.Spec.Containers[0].Resources.Requests[testGPU] = resource.MustParse(count)
		return p
	}
	x, y := testPod("x"), testPod("y")
	gangPair(x, y)
	// a would be an exact fit, but its rack has 9 free cards, versus 4 on c.
	checkBindings(t, a, b, c)([]*v1.Pod{occupied("a", "7"), occupied("c", "4"), x, y}, "x=c", "y=c")
	// Without topology labels, shape packing keeps two 4-card blocks free.
	a.Labels, b.Labels = nil, nil
	checkBindings(t, a, b)([]*v1.Pod{occupied("a", "4"), occupied("b", "3"), testPod("single")}, "single=b")
}

func fractionalNode(name string) *v1.Node {
	n := testNode(name, "0")
	n.Status.Allocatable[podutil.ResourceMilliGPU] = resource.MustParse("2000")
	n.Status.Allocatable[podutil.ResourceGPUMemory] = resource.MustParse("160")
	n.Annotations = map[string]string{podutil.EGPUCardsAnnotation: `{"a":{"milliGPU":1000,"gpuMemory":80},"b":{"milliGPU":1000,"gpuMemory":80}}`}
	return n
}

func fractionalPod(name, milli, memory string) *v1.Pod {
	p := testPod(name)
	p.Spec.Containers[0].Resources.Requests = v1.ResourceList{
		podutil.ResourceMilliGPU:  resource.MustParse(milli),
		podutil.ResourceGPUMemory: resource.MustParse(memory),
	}
	return p
}

func fractionalOccupant(node, card, milli, memory string) *v1.Pod {
	p := fractionalPod("busy-"+node+"-"+card, milli, memory)
	p.Spec.NodeName, p.Spec.SchedulerName = node, v1.DefaultSchedulerName
	p.Annotations = map[string]string{podutil.EGPUCardAnnotation: card}
	return p
}

func TestEGPURequiresBothDimensionsOnOneCard(t *testing.T) {
	a, b := fractionalNode("a"), fractionalNode("b")
	// Node a has 900 milliGPU and 75 memory free in aggregate. Neither
	// card fits the request. On node b, prefer the partially used card.
	busy := []*v1.Pod{fractionalOccupant("a", "a", "900", "10"), fractionalOccupant("a", "b", "200", "75")}
	p := fractionalPod("single", "700", "40")
	checkBindings(t, a)(append(busy, p))
	checkBindings(t, a, b)(append(busy, fractionalOccupant("b", "b", "250", "20"), p), "single=b/b")
	unknown := fractionalOccupant("b", "missing", "10", "1")
	checkBindings(t, b)([]*v1.Pod{unknown, p})
}

func TestEGPUGangBacktracksCardsAndHoldsReservations(t *testing.T) {
	// Free on a: 700/75, b: 950/30. x initially picks a, which blocks
	// y's memory demand. Only after backtracking to b can both be bound.
	a, b := fractionalOccupant("n", "a", "300", "5"), fractionalOccupant("n", "b", "50", "50")
	x, y := fractionalPod("x", "600", "25"), fractionalPod("y", "500", "65")
	gangPair(x, y)
	next := fractionalPod("z", "250", "10")
	run := checkBindings(t, fractionalNode("n"))
	run([]*v1.Pod{a, b, x, y}, "x=n/b", "y=n/a")
	// The watch still reports x and y as pending. Their reservations leave
	// 200/10 on a and 350/5 on b, so z must wait for an actual release.
	run([]*v1.Pod{a, b, x, y, next}, "x=n/b", "y=n/a")
	if x.Annotations[podutil.EGPUCardAnnotation] != "" || y.Annotations[podutil.EGPUCardAnnotation] != "" {
		t.Fatal("mutated informer Pod")
	}
	run([]*v1.Pod{b, x, y, next}, "x=n/b", "y=n/a", "z=n/a")
}

func TestEGPUIndependentUnitsReserveCardsBeforeBinding(t *testing.T) {
	x, y, z := fractionalPod("x", "600", "50"), fractionalPod("y", "600", "50"), fractionalPod("z", "450", "10")
	checkBindings(t, fractionalNode("n"))([]*v1.Pod{z, y, x}, "x=n/a", "y=n/b")
}
