package balancesche

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/runtime"
	framework "mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type allowMovements struct{ *runtime.PodScheduler }

func (allowMovements) CheckMovementItem(*v1.Pod) bool { return true }

// Use the exhaustive search as an oracle. Equal gains retain the first Pod
// and node in lexical order, including when the least loaded node is blocked.
func TestBoundedSearchMatchesExhaustiveSearch(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 9))
	h := allowMovements{runtime.NewPodScheduler()}
	h.SetParallelism(4)
	for round := range 100 {
		b := LoadBalance{Handle: h, Threshold: 60 + rng.IntN(41)}
		s := &cache.ReschedulingSnapshot{
			Nodes: map[string]*v1.Node{}, Pods: map[types.NamespacedName]*v1.Pod{},
			Infos: map[string]framework.NodeInfo{}, Requests: map[types.UID]framework.Resources{},
		}
		for i := range 12 {
			name := fmt.Sprintf("n%d", i)
			s.Nodes[name] = &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"zone": fmt.Sprint(i % 2)}}}
			info := framework.NodeInfo{Node: framework.Node{Name: name, Capacity: framework.Resources{MilliCPU: 8000, PodSlots: 10}}}
			count := rng.IntN(11)
			for j := range count {
				id := fmt.Sprintf("pod-%d-%d", i, j)
				p := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: id, UID: types.UID(id)}, Spec: v1.PodSpec{NodeName: name}}
				if j%2 == 0 {
					p.Spec.NodeSelector = map[string]string{"zone": fmt.Sprint(i % 2)}
				}
				r := framework.Resources{MilliCPU: int64(1+rng.IntN(4)) * 500, PodSlots: 1}
				s.Requests[p.UID] = r
				s.Pods[types.NamespacedName{Name: id}] = p
				info.Used = info.Used.Add(r)
			}
			s.Infos[name] = info
		}
		d, err := b.Detect(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		names := slices.Sorted(maps.Keys(s.Infos))
		var want []api.PodMovement
		var gain float64
		for _, p := range d.Pods {
			fit, err := h.FindNodesThatFitPod(s, p, names)
			if err != nil {
				t.Fatal(err)
			}
			used := s.Infos[p.Spec.NodeName].Used.MilliCPU
			req := s.Requests[p.UID].MilliCPU
			for _, name := range fit {
				target := float64(s.Infos[name].Used.MilliCPU+req) / 8000
				improvement := float64(used)/8000 - max(float64(used-req)/8000, target)
				if target < float64(b.Threshold)/100 && improvement > gain {
					gain = improvement
					want = []api.PodMovement{{Pod: p, PreviousNode: p.Spec.NodeName, TargetNode: name}}
				}
			}
		}
		got, err := b.Reschedule(t.Context(), s, d)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("round %d: got %v, %v, want %v", round, got, err, want)
		}
	}
}
