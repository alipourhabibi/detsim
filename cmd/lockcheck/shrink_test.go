//go:build simfaults

package main

import (
	"testing"

	lockharness "github.com/alipourhabibi/detsim/harness/lockserver"
	"github.com/alipourhabibi/detsim/hunt"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// The planted skip-sync bug fails seed 139. Its shrunk plan, replayed through
// Submit, still fails the same way, with fewer inputs.
func TestShrunkPlanStillFails(t *testing.T) {
	const seed = 139
	c := &checker{states: map[uint64]bool{}}
	c.nodes = []sys.Addr{lockharness.Addr(0)}
	for i := 1; i <= clients; i++ {
		c.nodes = append(c.nodes, lockharness.Addr(i))
	}
	plan := c.createPlan(seed, sim.NewStream(seed, sim.StreamFault))
	err := c.check(c.build(seed, plan, false))
	if err == nil {
		t.Fatalf("seed %d passed; the planted bug is no longer found", seed)
	}
	want := kind(err)

	small := hunt.Shrink(plan, func(p *hunt.Plan) bool {
		got := c.check(c.build(seed, p, false))
		return got != nil && kind(got) == want
	})
	if small.Len() >= plan.Len() {
		t.Fatalf("shrink kept %d of %d inputs", small.Len(), plan.Len())
	}
	if got := c.check(c.build(seed, small, true)); got == nil || kind(got) != want {
		t.Fatalf("the shrunk plan gives %v, want a %s failure", got, want)
	}
}
