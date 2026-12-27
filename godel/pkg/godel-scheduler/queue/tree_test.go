package queue

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

func nestedPod(name, path string) *v1.Pod {
	p := testPod(name)
	p.Annotations = map[string]string{GangAnnotation: "train", MinMemberAnnotation: "2", GangPathAnnotation: path}
	return p
}

func TestBuildTreeStablePaths(t *testing.T) {
	pods := []*v1.Pod{
		nestedPod("z", "m1:1/l0:2"),
		nestedPod("c", "m0:2/l1:1"),
		nestedPod("bound", "m1:1/l0:2"),
		nestedPod("b", "m0:2/l0:1"),
		nestedPod("a", "m1:1/l0:2"),
	}
	bound := map[types.UID]bool{pods[2].UID: true}
	tree, err := BuildTree(pods, bound)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(pods)
	again, err := BuildTree(pods, bound)
	if err != nil || !reflect.DeepEqual(tree, again) {
		t.Fatalf("informer order changed the tree: %v", err)
	}
	if tree.ID != "test/gang/train" || tree.MinMember != 2 || tree.Bound != 0 || len(tree.Pods) != 0 || len(tree.Children) != 2 {
		t.Fatalf("root=%+v", tree)
	}
	m0, m1 := tree.Children[0], tree.Children[1]
	if m0.ID != tree.ID+"/m0" || m0.MinMember != 2 || len(m0.Children) != 2 || m0.Children[0].ID != m0.ID+"/l0" || m0.Children[1].ID != m0.ID+"/l1" {
		t.Fatalf("first branch=%+v", m0)
	}
	if m1.ID != tree.ID+"/m1" || m1.MinMember != 1 || len(m1.Children) != 1 {
		t.Fatalf("second branch=%+v", m1)
	}
	leaf := m1.Children[0]
	if leaf.ID != m1.ID+"/l0" || leaf.Bound != 1 || leaf.MinMember != 2 || !slices.Equal(leaf.Pods, []string{"uid-a", "uid-z"}) {
		t.Fatalf("leaf=%+v", leaf)
	}
}

func TestBuildTreeRejectsInconsistentGroups(t *testing.T) {
	first := nestedPod("a", "m0:1/l0:1")
	for _, path := range []string{"", "m0", ":1", "m0:0", "m0:-1", "m0:+1", "m0: 1", "m0:1/", "/m0:1", "m0::1", "m0:1//l0:1", "m0:1/l0:", "..:1", "bad name:2", "m0:2/l1:1", "m0:1/l0:2", "m0:1", "m0:1/l0:1/extra:1"} {
		second := nestedPod("b", path)
		for _, pods := range [][]*v1.Pod{{first, second}, {second, first}} {
			if tree, err := BuildTree(pods, nil); err == nil || tree != nil {
				t.Errorf("accepted inconsistent path %q", path)
			}
		}
	}
	for name, mutate := range map[string]func(*v1.Pod){
		"mixed flat and nested": func(p *v1.Pod) { delete(p.Annotations, GangPathAnnotation) },
		"different root":        func(p *v1.Pod) { p.Annotations[GangAnnotation] = "other" },
		"different namespace":   func(p *v1.Pod) { p.Namespace = "other" },
		"inconsistent minimum":  func(p *v1.Pod) { p.Annotations[MinMemberAnnotation] = "1" },
		"duplicate UID":         func(p *v1.Pod) { p.UID = first.UID },
		"empty UID":             func(p *v1.Pod) { p.UID = "" },
	} {
		second := nestedPod("b", "m1:1/l0:1")
		mutate(second)
		if _, err := BuildTree([]*v1.Pod{first, second}, nil); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	flat := first.DeepCopy()
	delete(flat.Annotations, GangPathAnnotation)
	for _, pods := range [][]*v1.Pod{nil, {flat}, {testPod("single")}} {
		if tree, err := BuildTree(pods, nil); tree != nil || err != nil {
			t.Fatalf("legacy group: tree=%v err=%v", tree, err)
		}
	}
}

func TestHierarchyQueueEligibility(t *testing.T) {
	left := nestedPod("left", "workers:1/w0:2/r0:2")
	have := nestedPod("have", "workers:1/w0:2/r0:2")
	have.Spec.NodeName = "existing"
	right := nestedPod("right", "workers:1/w0:2/r1:2")
	held := nestedPod("held", "workers:1/w0:2/r1:2")
	fixed := nestedPod("fixed", "control:1")
	fixed.Spec.NodeName = "existing"
	pods := []*v1.Pod{left, have, right, held, fixed}
	// This flat member is gated, so neither its shape nor its UID is considered.
	gated := nestedPod("gated", "")
	delete(gated.Annotations, GangPathAnnotation)
	gated.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: "x"}}
	unsupported := nestedPod("unsupported", "workers:1/w0:2/r1:2")
	unsupported.Spec.Containers = []v1.Container{{Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"example.org/custom": resource.MustParse("1")}}}}
	ended := nestedPod("ended", "workers:1/w0:2/r1:2")
	ended.Status.Phase = v1.PodSucceeded
	pods = append(pods, gated, unsupported, ended)
	q := NewSchedulingQueue()
	now := time.Unix(100, 0)
	confirmed := false
	assumed := func(uid types.UID) (bool, bool) { return confirmed, uid == held.UID }
	groups := Groups(pods, "mini-scheduler", "nvidia.com/gpu", assumed)
	q.Sync(groups, now)
	if len(groups) != 1 || groups[0].invalid || len(groups[0].Pending) != 2 || groups[0].Bound != 2 || q.Due(now) {
		t.Fatalf("unexpected unresolved unit %+v", groups)
	}
	confirmed = true
	q.Sync(Groups(pods, "mini-scheduler", "nvidia.com/gpu", assumed), now)
	ready := q.Ready(now)
	if len(ready) != 1 || ready[0].Tree == nil || ready[0].Bound != 3 || ready[0].Tree.MinMember != ready[0].MinMember {
		t.Fatalf("missing confirmed member %+v", ready)
	}
	if ready[0].Tree.Satisfied(map[string]bool{string(left.UID): true}) {
		t.Fatal("an ineligible member reached the right leaf")
	}
	// Removing the confirmed UID leaves enough Pods overall, but r1 is short.
	pods = slices.Delete(pods, 3, 4)
	q.Sync(Groups(pods, "mini-scheduler", "nvidia.com/gpu", assumed), now)
	if q.Due(now) {
		t.Fatal("a short leaf satisfied a required branch")
	}
}

func TestPartialGangAnnotationsNeverScheduleStandalone(t *testing.T) {
	for _, annotations := range []map[string]string{
		{GangPathAnnotation: "w:1"},
		{MinMemberAnnotation: "1"},
		{GangAnnotation: "", MinMemberAnnotation: "1"},
		{GangAnnotation: "x", GangPathAnnotation: "w:1"},
		{GangAnnotation: "x", MinMemberAnnotation: "1", GangPathAnnotation: ""},
	} {
		p := testPod("orphan")
		p.Annotations = annotations
		groups := Groups([]*v1.Pod{p}, "mini-scheduler", "nvidia.com/gpu", func(types.UID) (bool, bool) { return false, false })
		if len(groups) != 1 || !groupWaiting(groups[0]) {
			t.Errorf("accepted incomplete membership %v", annotations)
		}
	}
}

func TestGangPathLimits(t *testing.T) {
	atLimit := strings.Repeat("child:1/", maxGangPathDepth-1) + "leaf:1"
	long := strings.Repeat("a", maxGangPathBytes-2) + ":1"
	for _, path := range []string{atLimit, long} {
		if _, err := BuildTree([]*v1.Pod{nestedPod("p", path)}, nil); err != nil {
			t.Fatalf("rejected valid boundary: %v", err)
		}
	}
	for _, path := range []string{atLimit + "/extra:1", "a" + long} {
		if _, err := BuildTree([]*v1.Pod{nestedPod("p", path)}, nil); err == nil {
			t.Fatal("accepted an over-limit path")
		}
	}
}
