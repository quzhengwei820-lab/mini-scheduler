package queue

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"mini-scheduler/godel/pkg/framework/api"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Limit both recursion depth and the memory required to materialize every
// intermediate path. The root annotation is separate from the child path.
const (
	maxGangPathDepth = 32
	maxGangPathBytes = 4096
)

func positiveMinimum(value string) (int, bool) {
	n, err := strconv.ParseUint(value, 10, strconv.IntSize-1)
	return int(n), err == nil && n > 0
}

func validGroupName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/:") &&
		!strings.ContainsFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

// BuildTree turns each relative child:min path into a shared hierarchy rooted
// at GroupKey. Callers provide only participating Pods and mark every active
// binding (including confirmed local bindings) in bound. Remaining UIDs are
// pending. Legacy flat groups and standalone Pods have no tree. Gang paths
// may contain at most 32 child entries and at most 4096 bytes.
func BuildTree(pods []*v1.Pod, bound map[types.UID]bool) (*api.GangGroup, error) {
	if len(pods) == 0 {
		return nil, nil
	}
	if pods[0] == nil {
		return nil, fmt.Errorf("nil gang member")
	}
	_, nested := pods[0].Annotations[GangPathAnnotation]
	root := &api.GangGroup{ID: GroupKey(pods[0])}
	byID := make(map[string]*api.GangGroup)
	seen := make(map[types.UID]bool, len(pods))
	for _, p := range pods {
		if p == nil || p.UID == "" || seen[p.UID] {
			return nil, fmt.Errorf("missing or duplicate member in %s", root.ID)
		}
		seen[p.UID] = true
		minimum, ok := MinMember(p)
		if !ok || GroupKey(p) != root.ID || root.MinMember != 0 && root.MinMember != minimum {
			return nil, fmt.Errorf("inconsistent root or minimum for %s", root.ID)
		}
		root.MinMember = minimum
		path, hasPath := p.Annotations[GangPathAnnotation]
		if hasPath != nested {
			return nil, fmt.Errorf("mixed flat and hierarchical members in %s", root.ID)
		}
		if !nested {
			continue
		}
		if len(path) > maxGangPathBytes || strings.Count(path, "/") >= maxGangPathDepth {
			return nil, fmt.Errorf("gang-path on %s exceeds %d bytes or %d levels", p.Name, maxGangPathBytes, maxGangPathDepth)
		}
		g := root
		for entry := range strings.SplitSeq(path, "/") {
			name, amount, _ := strings.Cut(entry, ":")
			minimum, ok := positiveMinimum(amount)
			if !validGroupName(name) || !ok {
				return nil, fmt.Errorf("invalid gang-path entry %q in %s", entry, p.Name)
			}
			if g.Bound != 0 || len(g.Pods) != 0 {
				return nil, fmt.Errorf("%s cannot contain both Pods and child groups", g.ID)
			}
			id := g.ID + "/" + name
			child := byID[id]
			if child == nil {
				child = &api.GangGroup{ID: id, MinMember: minimum}
				byID[id] = child
				g.Children = append(g.Children, child)
			} else if child.MinMember != minimum {
				return nil, fmt.Errorf("inconsistent minimum for %s", id)
			}
			g = child
		}
		if len(g.Children) != 0 {
			return nil, fmt.Errorf("%s cannot contain both Pods and child groups", g.ID)
		}
		if bound[p.UID] {
			g.Bound++
		} else {
			g.Pods = append(g.Pods, string(p.UID))
		}
	}
	if !nested {
		return nil, nil
	}
	// Informer order must not affect scheduling or queue change detection.
	byID[root.ID] = root
	for _, g := range byID {
		slices.Sort(g.Pods)
		slices.SortFunc(g.Children, func(a, b *api.GangGroup) int { return cmp.Compare(a.ID, b.ID) })
	}
	return root, nil
}
