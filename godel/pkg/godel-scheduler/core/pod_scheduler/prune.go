package podscheduler

import "mini-scheduler/godel/pkg/framework/api"

const maxPruneEntriesPerNode = 128

type nodeRejections struct {
	generation int64
	keys       map[api.Resources]api.PluginStatus
}

// pruningCache remembers negative resource-fit results for unchanged nodes.
type pruningCache map[string]nodeRejections

func (p pruningCache) lookup(pod api.Pod, node api.NodeInfo) *api.PluginStatus {
	rejections := p[node.Node.Name]
	if rejections.generation != node.Generation {
		// Readers never evict. record replaces a stale generation
		// between passes, while ForgetNode clears nodes leaving the snapshot.
		return nil
	}
	if status, exists := rejections.keys[pod.Requests]; exists {
		return &status
	}
	return nil
}

func (p pruningCache) record(pod api.Pod, node api.NodeInfo, status *api.PluginStatus) {
	name := node.Node.Name
	rejections := p[name]
	if rejections.keys == nil || rejections.generation != node.Generation {
		rejections = nodeRejections{
			generation: node.Generation,
			keys:       make(map[api.Resources]api.PluginStatus),
		}
	} else if len(rejections.keys) >= maxPruneEntriesPerNode {
		clear(rejections.keys)
	}
	rejections.keys[pod.Requests] = *status
	p[name] = rejections
}
