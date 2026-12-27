package aio

import (
	"testing"

	"mini-scheduler/godel/pkg/godel-scheduler/queue"

	v1 "k8s.io/api/core/v1"
)

func nestedMember(name, path string) *v1.Pod {
	p := testPod(name)
	p.Annotations = map[string]string{
		queue.GangAnnotation:      "training",
		queue.MinMemberAnnotation: "1",
		queue.GangPathAnnotation:  path,
	}
	return p
}

func TestHierarchicalAdmissionThroughBinding(t *testing.T) {
	// Root requires one WorkerSet. The WorkerSet needs one complete worker.
	// A worker needs two roles, with two Pods each.
	a := nestedMember("a", "set:1/w0:2/r0:2")
	b := nestedMember("b", "set:1/w0:2/r0:2")
	c := nestedMember("c", "set:1/w0:2/r1:2")
	d := nestedMember("d", "set:1/w0:2/r1:2")
	other := nestedMember("e", "set:1/w1:2/r0:2")
	run := checkBindings(t, testNode("n", "8"))
	// Four Pods exist but no Worker has two complete roles.
	run([]*v1.Pod{a, b, c, other})
	run([]*v1.Pod{a, b, c, d, other}, "a=n", "b=n", "c=n", "d=n")
}

func TestHierarchyBoundMembersCountAtLeafOnly(t *testing.T) {
	a := nestedMember("a", "left:2/x:2")
	b := nestedMember("b", "left:2/x:2")
	a.Spec.NodeName, b.Spec.NodeName = "n", "n"
	c := nestedMember("c", "left:2/y:2")
	d := nestedMember("d", "left:2/y:2")
	run := checkBindings(t, testNode("n", "4"))
	run([]*v1.Pod{a, b, c})
	run([]*v1.Pod{a, b, c, d}, "c=n", "d=n")
}
