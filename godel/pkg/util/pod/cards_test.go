package pod

import (
	"testing"

	"mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDeviceInventory(t *testing.T) {
	n := &v1.Node{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{}}, Status: v1.NodeStatus{Allocatable: v1.ResourceList{
		ResourceMilliGPU: resource.MustParse("2000"), ResourceGPUMemory: resource.MustParse("160"),
	}}}
	for _, raw := range []string{"", "{}", "bad JSON", `{"":{"milliGPU":1000,"gpuMemory":80}}`,
		`{"a":{"milliGPU":1001,"gpuMemory":80}}`, `{"a":{"milliGPU":1000,"gpuMemory":81},"b":{"milliGPU":1000,"gpuMemory":80}}`,
	} {
		n.Annotations[EGPUCardsAnnotation] = raw
		if Cards(n) != nil {
			t.Fatalf("accepted invalid device inventory %q", raw)
		}
	}
	n.Annotations[EGPUCardsAnnotation] = `{"b":{"milliGPU":1000,"gpuMemory":80},"a":{"milliGPU":1000,"gpuMemory":80}}`
	cards := Cards(n)
	if cards == nil || len(*cards) != 2 || (*cards)[0].ID != "a" {
		t.Fatalf("bad inventory %+v", cards)
	}
	p := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{EGPUCardAnnotation: "b"}}}
	request := api.Resources{MilliGPU: 500, GPUMemory: 50}
	after := AccountCard(cards, p, request)
	if after == nil || (*after)[1].Used != request || (*cards)[1].Used.IsEGPU() {
		t.Fatal("allocation not isolated")
	}
	if AccountCard(after, p, request) != nil || AccountCard(cards, p, api.Resources{MilliGPU: 50}) != nil {
		t.Fatal("overcommit or incomplete device accounting")
	}
}

func TestEGPURequestShape(t *testing.T) {
	gpu := v1.ResourceName("nvidia.com/gpu")
	for _, r := range []v1.ResourceList{
		{ResourceMilliGPU: resource.MustParse("200")},
		{ResourceGPUMemory: resource.MustParse("20")},
		{ResourceMilliGPU: resource.MustParse("1001"), ResourceGPUMemory: resource.MustParse("20")},
		{ResourceMilliGPU: resource.MustParse("200"), ResourceGPUMemory: resource.MustParse("20"), gpu: resource.MustParse("1")},
	} {
		if UnsupportedPod(&v1.Pod{}, r, gpu) == nil {
			t.Fatalf("accepted unsupported request %v", r)
		}
	}
}
