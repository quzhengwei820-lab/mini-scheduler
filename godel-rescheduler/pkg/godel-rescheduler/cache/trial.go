package cache

import (
	framework "mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Trial holds one private allocation view per planner. Each speculative
// movement replaces exactly two node entries and one Pod. Keep their old
// values instead of cloning every other Pod for each source.
type Trial struct {
	*ReschedulingSnapshot
	undo []allocation
}

type allocation struct {
	key      types.NamespacedName
	pod      *v1.Pod
	from, to framework.NodeInfo
}

func (s *ReschedulingSnapshot) NewTrial() *Trial {
	return &Trial{ReschedulingSnapshot: s.Clone()}
}

func (t *Trial) Move(p *v1.Pod, target, card string) error {
	key := types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
	old := allocation{key: key, pod: t.Pods[key], from: t.Infos[p.Spec.NodeName], to: t.Infos[target]}
	if err := t.AssumeCard(p, target, card); err != nil {
		return err
	}
	t.undo = append(t.undo, old)
	return nil
}

func (t *Trial) Commit() {
	clear(t.undo)
	t.undo = t.undo[:0]
}

func (t *Trial) Rollback() {
	for i := len(t.undo) - 1; i >= 0; i-- {
		u := &t.undo[i]
		t.Pods[u.key] = u.pod
		t.Infos[u.from.Node.Name] = u.from
		t.Infos[u.to.Node.Name] = u.to
	}
	t.Commit()
}
