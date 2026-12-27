package cache

import (
	"testing"

	"mini-scheduler/godel/pkg/framework/api"
)

func TestCacheSnapshotClonesNodesAndRestoresLocalChanges(t *testing.T) {
	cache := New()
	if err := cache.UpsertNode(api.Node{Name: "n", Capacity: api.Resources{GPU: 2}}); err != nil {
		t.Fatal(err)
	}
	cache.SyncSnapshot()
	cached := cache.nodes.Get("n").(*nodeState)
	snapshot := cache.snapshot.Get("n").(*nodeState)
	if snapshot == cached || snapshot.GetGeneration() != cached.GetGeneration() {
		t.Fatal("snapshot must clone node state with its cache generation")
	}

	local := *snapshot
	local.node.ObservedUsage.GPU = 1
	cache.snapshot.Set("n", &local)
	cache.snapshot.Set("local-only", &nodeState{})
	if upserts, deletes := cache.SyncSnapshot(); upserts != 1 || deletes != 1 {
		t.Fatalf("sync = (%d, %d), want (1, 1)", upserts, deletes)
	}
	if cache.snapshot.Get("n").(*nodeState).node.ObservedUsage.GPU != 0 || cache.snapshot.Get("local-only") != nil {
		t.Fatal("snapshot-local edits leaked past refresh")
	}
}
