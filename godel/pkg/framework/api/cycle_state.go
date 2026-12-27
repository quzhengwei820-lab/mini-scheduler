package api

import "maps"

type PluginCode uint8

const (
	Success PluginCode = iota
	Unschedulable
	PluginError
)

type PluginStatus struct {
	Code   PluginCode
	Reason string
	Plugin string
}

func (s *PluginStatus) IsSuccess() bool { return s == nil || s.Code == Success }

// CycleState is private to a scheduling attempt. Plugins publish immutable
// values under their own keys so branches can safely clone the state.
type CycleState struct {
	data map[string]any
}

func (s *CycleState) Write(key string, value any) {
	if s.data == nil {
		s.data = make(map[string]any)
	}
	s.data[key] = value
}

func (s *CycleState) Read(key string) (any, bool) {
	value, ok := s.data[key]
	return value, ok
}

func (s *CycleState) Clone() *CycleState {
	return &CycleState{data: maps.Clone(s.data)}
}

// NodeInfo contains observed use and the active branch's temporary reservations.
type NodeInfo struct {
	Node       Node
	Used       Resources
	Generation int64
}

func (n NodeInfo) Free() Resources { return n.Node.Capacity.Sub(n.Used) }

type NodeGroup struct {
	Name  string
	Nodes []NodeInfo
}
