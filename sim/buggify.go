package sim

import (
	"slices"

	"github.com/alipourhabibi/detsim/sys"
)

// Buggify says whether to take the bad path at a marked place in the protocol.
func (c *ctx) Buggify(name string) bool {
	c.check()
	return c.sim.buggify(c.self, name)
}

func (s *Sim) buggify(node sys.Addr, name string) bool {
	// Count every visit, even when off. Without this you cannot tell a point
	// that never fired from a point the code never reached. See BuggifyCounts.
	s.buggifySeen[name]++

	if !s.buggifyOn[name] {
		return false
	}

	s.buggifyFired[name]++
	s.emit(Record{Kind: RecBuggify, Proc: s.node(node).ident, Name: name})
	return true
}

// setBuggify turns on the points the Plan chose. Called by Plan.Apply.
// SetBuggify replaces the set of buggify points that are on. Call it before
// Start, or the first OnStart misses them.
func (s *Sim) SetBuggify(names []string) {
	if s.started {
		panic("sim: SetBuggify after Start: buggify would miss the first OnStart")
	}
	clear(s.buggifyOn)
	for _, n := range names {
		s.buggifyOn[n] = true
	}
}

// BuggifyCount is how often one point was reached and how often it fired.
type BuggifyCount struct {
	Name  string
	Seen  int
	Fired int
}

// BuggifyCounts reports every point this run reached.
//
// Seen counts visits. Fired counts the ones that took the bad path. A point
// with Seen of zero means the code never got there in this run.
//
// Sorted by name, not map order.
func (s *Sim) BuggifyCounts() []BuggifyCount {
	out := make([]BuggifyCount, 0, len(s.buggifySeen))
	for name, seen := range s.buggifySeen {
		out = append(out, BuggifyCount{
			Name:  name,
			Seen:  seen,
			Fired: s.buggifyFired[name],
		})
	}
	slices.SortFunc(out, func(a, b BuggifyCount) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		default:
			return 0
		}
	})
	return out
}
