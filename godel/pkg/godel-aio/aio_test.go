package aio

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

const testGPU v1.ResourceName = "nvidia.com/gpu"

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

type fixture struct {
	*AIO
	now func() time.Time
}

func (f *fixture) reconcile(ctx context.Context, pods []*v1.Pod, nodes []*v1.Node) (bool, error) {
	return f.Reconcile(ctx, common.Snapshot{Pods: pods, Nodes: nodes, Now: f.now()})
}

func bindingFixture(t *testing.T, respond func(v1.Binding) int, plugins ...api.Plugin) *fixture {
	t.Helper()
	client, err := coreclient.NewForConfig(&rest.Config{
		Host:          "https://api.invalid",
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			var binding v1.Binding
			if err := json.NewDecoder(req.Body).Decode(&binding); err != nil {
				t.Fatalf("decode Binding: %v", err)
			}
			if req.Method != http.MethodPost || req.URL.Path != "/api/v1/namespaces/test/pods/"+binding.Name+"/binding" {
				t.Errorf("unexpected request: %s %s", req.Method, req.URL.Path)
			}
			if binding.Namespace != "test" || binding.UID != types.UID("uid-"+binding.Name) ||
				binding.ResourceVersion != "1" || binding.Target.Kind != "Node" || binding.Target.Name == "" {
				t.Errorf("unexpected Binding: %+v", binding)
			}
			code := respond(binding)
			status := `{"apiVersion":"v1","kind":"Status","status":"Success"}`
			if code >= 400 {
				status = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"InternalError","code":500}`
			}
			return &http.Response{
				StatusCode: code, Header: http.Header{"Content-Type": {"application/json"}},
				Body: io.NopCloser(strings.NewReader(status)),
			}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{New(client, "mini-scheduler", testGPU, false, plugins...), time.Now}
}

func testPod(name string) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "test", UID: types.UID("uid-" + name), ResourceVersion: "1"},
		Spec: v1.PodSpec{
			SchedulerName: "mini-scheduler",
			Containers: []v1.Container{{
				Name: "worker", Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{testGPU: resource.MustParse("1")},
				},
			}},
		},
	}
}

func testNode(name, gpu string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
		Status: v1.NodeStatus{
			Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
			Allocatable: v1.ResourceList{
				testGPU: resource.MustParse(gpu), v1.ResourcePods: resource.MustParse("100"),
			},
		},
	}
}

func TestReconcileGangAndAccountForAllBoundPods(t *testing.T) {
	var bound []string
	c := bindingFixture(t, func(binding v1.Binding) int {
		bound = append(bound, binding.Name+"="+binding.Target.Name)
		return http.StatusCreated
	})
	now := time.Unix(100, 0)
	c.now = func() time.Time { return now }
	a, b, single, other := testPod("gang-a"), testPod("gang-b"), testPod("single"), testPod("other")
	for _, pod := range []*v1.Pod{a, b} {
		pod.Annotations = map[string]string{queue.GangAnnotation: "train", queue.MinMemberAnnotation: "2"}
		pod.Spec.NodeSelector = map[string]string{"pool": "training"}
	}
	b.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: "example.com/wait"}}
	other.Spec.NodeName = "packed"
	other.Spec.SchedulerName = "default-scheduler"
	nodes := []*v1.Node{testNode("packed", "2"), testNode("empty", "1")}
	for _, node := range nodes {
		node.Labels = map[string]string{"pool": "training"}
	}
	pods := []*v1.Pod{a, b, other}
	if _, err := c.reconcile(t.Context(), pods, nodes); err != nil || len(bound) != 0 {
		t.Fatalf("before gate opens: bindings=%v, err=%v", bound, err)
	}
	b = b.DeepCopy()
	b.Spec.SchedulingGates = nil
	pods[1] = b
	pods = append(pods, single)
	if _, err := c.reconcile(t.Context(), pods, nodes); err != nil ||
		!slices.Equal(bound, []string{"gang-a=packed", "gang-b=empty"}) {
		t.Fatalf("after gate opens: bindings=%v, err=%v", bound, err)
	}
	if _, err := c.reconcile(t.Context(), pods, nodes); err != nil || len(bound) != 2 {
		t.Fatalf("with stale watch: bindings=%v, err=%v", bound, err)
	}
	a, b = a.DeepCopy(), b.DeepCopy()
	a.Spec.NodeName, b.Spec.NodeName = "packed", "empty"
	now = now.Add(time.Second)     // Respect the failed single Pod's backoff.
	pods = []*v1.Pod{a, b, single} // Another scheduler's Pod was deleted.
	if _, err := c.reconcile(t.Context(), pods, nodes); err != nil ||
		!slices.Equal(bound, []string{"gang-a=packed", "gang-b=empty", "single=packed"}) {
		t.Fatalf("after observation and release: bindings=%v, err=%v", bound, err)
	}
}

func TestAmbiguousBindingReservesUntilObservation(t *testing.T) {
	var requests []string
	c := bindingFixture(t, func(binding v1.Binding) int {
		requests = append(requests, binding.Name+"="+binding.Target.Name)
		if len(requests) == 1 {
			return http.StatusInternalServerError
		}
		return http.StatusCreated
	})
	now := time.Unix(100, 0)
	c.now = func() time.Time { return now }
	a, b := testPod("a"), testPod("b")
	nodes := []*v1.Node{testNode("n1", "1")}
	pods := []*v1.Pod{a, b}
	run := func(ctx context.Context, retryWanted bool, want ...string) {
		t.Helper()
		retry, err := c.reconcile(ctx, pods, nodes)
		if err != nil || retry != retryWanted || !slices.Equal(want, requests) {
			t.Fatalf("reconcile: bindings=%v, retry=%t, err=%v", requests, retry, err)
		}
	}
	run(t.Context(), true, "a=n1")
	now = now.Add(time.Second)
	run(t.Context(), false, "a=n1", "a=n1")
	// The Watch now reports A's binding and B can only use a different node.
	a = a.DeepCopy()
	a.Spec.NodeName, a.ResourceVersion = "n1", "2"
	pods[0] = a
	nodes = append(nodes, testNode("n2", "1"))
	now = now.Add(time.Second)
	run(t.Context(), false, "a=n1", "a=n1", "b=n2")
	if communicator.Assumed(c.comm.Observe(pods)[0], "mini-scheduler") {
		t.Fatal("A still has a reservation after the binding was observed")
	}
}

func TestIgnoresOtherSchedulersAndUnsupportedPods(t *testing.T) {
	c := bindingFixture(t, func(binding v1.Binding) int {
		t.Errorf("unexpected binding for %s", binding.Name)
		return http.StatusCreated
	})
	other, constrained, tainted, claim := testPod("other"), testPod("selector"), testPod("tainted"), testPod("claim")
	other.Spec.SchedulerName = "default-scheduler"
	constrained.Spec.NodeSelector = map[string]string{"pool": "different"}
	constrained.Spec.Tolerations = []v1.Toleration{{Operator: v1.TolerationOpExists}}
	claim.Spec.ResourceClaims = []v1.PodResourceClaim{{Name: "gpu"}}
	claim.Spec.Tolerations = constrained.Spec.Tolerations
	node := testNode("n", "4")
	node.Spec.Taints = []v1.Taint{{Key: "reserved", Effect: v1.TaintEffectNoSchedule}}
	if _, err := c.reconcile(t.Context(), []*v1.Pod{other, constrained, tainted, claim}, []*v1.Node{node}); err != nil {
		t.Fatal(err)
	}
}
func TestAIOUsesPriorityWithoutPreemptionAndBacksOff(t *testing.T) {
	var bindings []string
	c := bindingFixture(t, func(b v1.Binding) int { bindings = append(bindings, b.Name); return 201 })
	now := time.Unix(100, 0)
	c.now = func() time.Time { return now }
	low, high := testPod("a-low"), testPod("z-high")
	lp, hp := int32(1), int32(10)
	low.Spec.Priority, high.Spec.Priority = &lp, &hp
	pods := []*v1.Pod{low, high}
	nodes := []*v1.Node{testNode("n", "1")}
	if _, err := c.reconcile(t.Context(), pods, nodes); err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 1 || bindings[0] != high.Name {
		t.Fatalf("bindings=%v", bindings)
	}
	if c.scheduler.Due(now.Add(time.Second)) || !c.scheduler.Due(now.Add(time.Minute)) {
		t.Fatal("failed Pod not parked")
	}
	if _, err := c.reconcile(t.Context(), pods, nodes); err != nil {
		t.Fatal(err)
	}
	if c.scheduler.Due(now) || len(bindings) != 1 {
		t.Fatal("failed Pod retried without event")
	}
}

func TestAmbiguousBindingRetriesRespectBackoff(t *testing.T) {
	calls := 0
	c := bindingFixture(t, func(v1.Binding) int { calls++; return 500 })
	now := time.Unix(100, 0)
	c.now = func() time.Time { return now }
	pods := []*v1.Pod{testPod("a")}
	nodes := []*v1.Node{testNode("n", "1")}
	reconcile := func(want int) {
		t.Helper()
		if _, err := c.reconcile(t.Context(), pods, nodes); err != nil {
			t.Fatal(err)
		}
		if calls != want {
			t.Fatalf("binding requests=%d, want=%d", calls, want)
		}
	}
	reconcile(1)
	reconcile(1)
	now = now.Add(time.Second)
	reconcile(2)
	now = now.Add(time.Second)
	reconcile(2)
	now = now.Add(time.Second)
	reconcile(3)
	if !communicator.Assumed(c.comm.Observe(pods)[0], "mini-scheduler") {
		t.Fatal("uncertain binding lost resource reservation")
	}
}

type failingLocator struct{}

func (failingLocator) Name() string { return "failing-locator" }
func (failingLocator) Locating(_ *api.CycleState, g api.Gang, nodes []api.NodeInfo) ([]api.NodeInfo, *api.PluginStatus) {
	if g.ID == "test/pod/a" {
		return nil, &api.PluginStatus{Code: api.PluginError, Reason: "temporary failure"}
	}
	return nodes, nil
}

func TestAIOPluginFailureBacksOffAndContinues(t *testing.T) {
	var bound []string
	c := bindingFixture(t, func(b v1.Binding) int { bound = append(bound, b.Name); return 201 }, failingLocator{})
	now := time.Unix(100, 0)
	c.now = func() time.Time { return now }
	pods := []*v1.Pod{testPod("a"), testPod("b")}
	nodes := []*v1.Node{testNode("n", "1")}
	if _, err := c.reconcile(t.Context(), pods, nodes); err != nil {
		t.Fatal(err)
	}
	if len(bound) != 1 || bound[0] != "b" {
		t.Fatalf("bindings=%v", bound)
	}
	if c.scheduler.Due(now) || !c.scheduler.Due(now.Add(time.Second)) {
		t.Fatal("plugin failure did not enter backoff")
	}
}
