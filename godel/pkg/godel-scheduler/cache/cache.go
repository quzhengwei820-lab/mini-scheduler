package cache

import (
	"fmt"

	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/util/generationstore"
)

// Cache holds observed node state and the incremental snapshot used for planning.
// The scheduler serializes access across an entire planning cycle.
type Cache struct {
	nodes        generationstore.ListStore
	snapshot     generationstore.RawStore
	deletedNodes map[string]struct{}
}

func New() Cache {
	return Cache{
		nodes:        generationstore.NewListStore(),
		snapshot:     generationstore.NewRawStore(),
		deletedNodes: make(map[string]struct{}),
	}
}

func (c *Cache) UpsertNode(node api.Node) error {
	if node.Name == "" || !node.Capacity.Valid() || !node.ObservedUsage.Valid() {
		return fmt.Errorf("invalid node: %+v", node)
	}
	current, exists := c.getNode(node.Name)
	if exists && current.node.Equal(node) {
		return nil
	}
	c.nodes.Set(node.Name, &nodeState{node: node})
	return nil
}

func (c *Cache) DeleteNode(name string) {
	if c.nodes.Get(name) != nil {
		c.nodes.Delete(name)
		c.deletedNodes[name] = struct{}{}
	}
}

// AssumePod reserves capacity until the next observed node view replaces it.
func (c *Cache) AssumePod(name, card string, requests api.Resources) error {
	current, exists := c.getNode(name)
	if !exists {
		return fmt.Errorf("node %q disappeared", name)
	}
	node := current.node
	if requests.IsEGPU() {
		cards, ok := node.Cards.WithUsage(card, requests)
		if !ok {
			return fmt.Errorf("cannot reserve %s/%s", name, card)
		}
		node.Cards = cards
	}
	node.ObservedUsage = node.ObservedUsage.Add(requests)
	return c.UpsertNode(node)
}
