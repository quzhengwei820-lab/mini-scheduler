package cache

import (
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/util/generationstore"
)

type nodeState struct {
	node       api.Node
	generation int64
}

var _ generationstore.StoredObj = (*nodeState)(nil)

func (n *nodeState) GetGeneration() int64           { return n.generation }
func (n *nodeState) SetGeneration(generation int64) { n.generation = generation }

func (c *Cache) getNode(name string) (nodeState, bool) {
	if stored := c.nodes.Get(name); stored != nil {
		return *stored.(*nodeState), true
	}
	return nodeState{}, false
}

// RangeSnapshot visits each node's copied data and version from the current snapshot.
func (c *Cache) RangeSnapshot(visit func(node api.Node, used api.Resources, generation int64)) {
	c.snapshot.Range(func(_ string, obj generationstore.StoredObj) {
		state := obj.(*nodeState)
		visit(state.node, state.node.ObservedUsage, state.GetGeneration())
	})
}

// SyncSnapshot copies changed nodes and snapshot-local writes through the same callback as
// Godel. The cache owns one snapshot, so its delete set can be drained on sync.
func (c *Cache) SyncSnapshot() (upserts, deletes int) {
	for name := range c.snapshot.UpdatedSet() {
		if c.nodes.Get(name) == nil {
			c.deletedNodes[name] = struct{}{}
		}
	}
	c.nodes.UpdateRawStore(c.snapshot, func(name string, obj generationstore.StoredObj) {
		clone := *obj.(*nodeState)
		c.snapshot.Set(name, &clone)
		upserts++
	}, func() {
		for name := range c.deletedNodes {
			if c.nodes.Get(name) == nil && c.snapshot.Get(name) != nil {
				c.snapshot.Delete(name)
				deletes++
			}
		}
		clear(c.deletedNodes)
		c.snapshot.ResetUpdatedSet()
	})
	return upserts, deletes
}
