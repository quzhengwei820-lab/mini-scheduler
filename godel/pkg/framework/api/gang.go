package api

// GangGroup mirrors one LSU in a scheduling tree. A leaf counts Pods, while
// a parent counts only those direct children that reach their own minimum.
type GangGroup struct {
	ID        string // Full path from the root unit.
	MinMember int
	Bound     int      // Active bound members of this leaf.
	Pods      []string // Sorted pending Pod UIDs of this leaf.
	Children  []*GangGroup
}

// Satisfied checks a proposed set of pending Pods against the whole subtree.
// Passing nil checks what is already satisfied by bound Pods alone.
func (g *GangGroup) Satisfied(selected map[string]bool) bool {
	if g == nil || g.MinMember < 1 {
		return false
	}
	if len(g.Children) == 0 {
		count := g.Bound
		for _, uid := range g.Pods {
			if selected[uid] {
				count++
			}
		}
		return count >= g.MinMember
	}
	count := 0
	for _, child := range g.Children {
		if child.Satisfied(selected) {
			count++
		}
	}
	return count >= g.MinMember
}
