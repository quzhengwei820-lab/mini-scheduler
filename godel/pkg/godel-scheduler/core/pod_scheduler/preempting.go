package podscheduler

import "mini-scheduler/godel/pkg/framework/api"

func (s *Scheduler) SearchVictims(gang api.Gang, priority int32, victims []api.Victim) ([]api.Victim, *api.PluginStatus) {
	state := &api.CycleState{}
	if status := s.preemption.RunPreSearchingPlugins(state, gang, priority); status != nil {
		return nil, status
	}
	found := make([]api.Victim, 0, len(victims))
	for _, victim := range victims {
		status := s.preemption.RunVictimSearchingPlugins(state, victim)
		switch {
		case status == nil:
			found = append(found, victim)
		case status.Code == api.PluginError:
			return nil, status
		}
	}
	s.preemption.RunVictimSortingPlugins(state, found)
	return found, nil
}
