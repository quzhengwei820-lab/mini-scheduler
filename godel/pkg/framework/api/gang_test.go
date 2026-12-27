package api

import "testing"

func TestGangGroupSatisfied(t *testing.T) {
	// One child is already satisfied. The other needs two complete leaves.
	tree := &GangGroup{MinMember: 2, Children: []*GangGroup{
		{MinMember: 2, Bound: 2},
		{MinMember: 2, Children: []*GangGroup{
			{MinMember: 2, Pods: []string{"a", "b", "c"}},
			{MinMember: 2, Bound: 1, Pods: []string{"d"}},
		}},
	}}
	if tree.Satisfied(nil) {
		t.Fatal("bound members from a single child satisfied the root")
	}
	selection := map[string]bool{"a": true, "b": true, "c": true, "d": false, "unrelated": true}
	if tree.Satisfied(selection) {
		t.Fatal("excess Pods in one leaf counted for its sibling")
	}
	selection["d"] = true
	if !tree.Satisfied(selection) {
		t.Fatal("bound and selected leaf members did not satisfy their parents")
	}
	tree.MinMember = 1
	if !tree.Satisfied(nil) {
		t.Fatal("an optional child prevented admission")
	}
}
