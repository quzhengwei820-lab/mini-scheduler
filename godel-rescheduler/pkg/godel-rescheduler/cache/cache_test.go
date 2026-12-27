package cache_test

import (
	"testing"

	"mini-scheduler/godel-rescheduler/internal/demo"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"

	v1 "k8s.io/api/core/v1"
)

func TestProjectionAndPodReplacement(t *testing.T) {
	cfg := config.Default()
	store := cache.New(cfg.GPUResource)
	objs := demo.Objects(cfg)
	for _, o := range objs {
		store.Upsert(o)
	}
	original := objs[3].(*v1.Pod)
	s := store.UpdateSnapshot()
	if err := s.AssumePod(original, "node-b"); err != nil {
		t.Fatal(err)
	}
	if original.Spec.NodeName != "node-a" || s.Infos["node-a"].Used.MilliCPU != 3000 || s.Infos["node-a"].Node.ObservedUsage.MilliCPU != 4000 {
		t.Fatal("trial placement leaked into the observed state")
	}
	replacement := original.DeepCopy()
	replacement.UID = "new"
	store.Upsert(replacement)
	store.Delete(original)
	if store.UpdateSnapshot().Infos["node-a"].Used.MilliCPU != 4000 {
		t.Fatal("stale delete removed replacement")
	}
	done := replacement.DeepCopy()
	done.Status.Phase = v1.PodSucceeded
	store.Upsert(done)
	if store.UpdateSnapshot().Infos["node-a"].Used.MilliCPU != 3000 {
		t.Fatal("terminal pod still charged")
	}
}
