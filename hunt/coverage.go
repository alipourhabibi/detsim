package hunt

import (
	"hash/fnv"
	"maps"
	"slices"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// Coverage counts the distinct global states a run passed through, from state
// records. It needs Config.StateRecs.
//
// A global state is what every process believes at the end of a step, plus
// which machines are down. Merge the states of a sweep to see if seeds explore
// new ground or the same few states again and again.
type Coverage struct {
	current map[sys.Addr]string // process address to its last state string
	down    map[string]bool     // machine names
	seen    map[uint64]bool
}

func NewCoverage() *Coverage {
	return &Coverage{current: map[sys.Addr]string{}, down: map[string]bool{}, seen: map[uint64]bool{}}
}

func (c *Coverage) Observe(r sim.Record) {
	switch r.Kind {
	case sim.RecState:
		// by address, not identity: the same belief after a restart is the
		// same state
		c.current[sim.AddrOf(r.Proc)] = r.Detail
	case sim.RecMachineCrash:
		c.down[r.Name] = true
		for a := range c.current {
			if machineOf(a) == r.Name {
				delete(c.current, a)
			}
		}
	case sim.RecRestarted:
		delete(c.down, r.Name)
	case sim.RecStepEnd:
		c.seen[c.global()] = true
	}
}

// global hashes the current global state, in sorted order so map order can't
// reach it.
func (c *Coverage) global() uint64 {
	h := fnv.New64a()
	for _, a := range slices.Sorted(maps.Keys(c.current)) {
		h.Write([]byte(string(a) + "\x00" + c.current[a] + "\x00"))
	}
	for _, m := range slices.Sorted(maps.Keys(c.down)) {
		h.Write([]byte(m + "\x00down\x00"))
	}
	return h.Sum64()
}

// States returns the hash of every distinct global state seen, sorted.
func (c *Coverage) States() []uint64 {
	return slices.Sorted(maps.Keys(c.seen))
}

func machineOf(a sys.Addr) string {
	s := string(a)
	for i := range len(s) {
		if s[i] == '/' {
			return s[:i]
		}
	}
	return s
}
