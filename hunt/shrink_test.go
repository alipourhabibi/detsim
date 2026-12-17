package hunt

import (
	"testing"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// builds a pred function that fails on given nodes
func failsIfContains(nodes ...sys.Addr) func(*Plan) bool {
	return func(p *Plan) bool {
		seen := map[sys.Addr]bool{}
		for _, f := range p.Inputs {
			if c, ok := f.In.(sim.Crash); ok {
				seen[c.Machine] = true
			}
		}
		for _, n := range nodes {
			if !seen[n] {
				return false
			}
		}
		return true
	}
}

// padded builds a plan with 20 pauses that do not matter, plus one crash per
// listed node. Shrink should end up with only the crashes.
func padded(crashNodes ...sys.Addr) *Plan {
	p := &Plan{}
	at := sim.Time(0)
	for i := range 20 {
		at += 100
		p.Inputs = append(p.Inputs, Scheduled{at, sim.Pause{Machine: n(i % 5), Duration: 10}})
	}
	for _, n := range crashNodes {
		at += 100
		p.Inputs = append(p.Inputs, Scheduled{at, sim.Crash{Machine: n, Downtime: 50}})
	}
	return p
}

func TestShrinkPreservesFailure(t *testing.T) {
	fails := failsIfContains(n(2), n(3))
	p := padded(n(2), n(3))

	if !fails(p) {
		t.Fatal("setup: the original plan does not fail")
	}

	got := Shrink(p, fails)
	if !fails(got) {
		t.Fatal("shrunk plan no longer fails")
	}
}

func TestShrinkRemovesIrrelevantFaults(t *testing.T) {
	fails := failsIfContains(n(2), n(3))
	p := padded(n(2), n(3))

	got := Shrink(p, fails)
	if got.Len() != 2 {
		t.Fatalf("shrink left %d faults, want 2 (only the two crashes)\n%s",
			got.Len(), got)
	}
}

func TestShrinkDoesNotMutateInput(t *testing.T) {
	fails := failsIfContains(n(2))
	p := padded(n(2))
	before := p.String()

	Shrink(p, fails)

	if p.String() != before {
		t.Fatal("Shrink mutated its input plan")
	}
}

func TestShrinkOnMinimalPlanChangesNothing(t *testing.T) {
	fails := failsIfContains(n(1), n(2), n(3))
	p := &Plan{Inputs: []Scheduled{
		{100, sim.Crash{Machine: n(1), Downtime: 1}},
		{200, sim.Crash{Machine: n(2), Downtime: 1}},
		{300, sim.Crash{Machine: n(3), Downtime: 1}},
	}}
	before := p.String()

	got := Shrink(p, fails)

	if got.String() != before {
		t.Fatalf("shrink changed a minimal plan:\nwas:\n%s\nnow:\n%s", before, got)
	}
}

// A plan that never fails has nothing removable, so every removal is rejected
// and the plan comes back whole.
func TestShrinkOnPassingPlanChangesNothing(t *testing.T) {
	never := func(*Plan) bool { return false }
	p := padded()
	before := p.String()

	defer func() {
		if recover() == nil {
			t.Fatal("Shrink called on plan that does not fail did not panic")
		}
	}()

	got := Shrink(p, never)

	if got.String() != before {
		t.Fatalf("shrink changed a plan that never fails:\nwas:\n%s\nnow:\n%s",
			before, got)
	}
}

func TestShrinkIsDeterministic(t *testing.T) {
	fails := failsIfContains(n(2), n(3))
	a := Shrink(padded(n(2), n(3)), fails)
	b := Shrink(padded(n(2), n(3)), fails)

	if a.String() != b.String() {
		t.Fatal("Shrink produced different results for the same input")
	}
}

func TestShrinkHalvesValues(t *testing.T) {
	fails := failsIfContains(n(2))
	p := &Plan{Inputs: []Scheduled{{100, sim.Crash{Machine: n(2), Downtime: 487}}}}

	got := Shrink(p, fails)

	if d := got.Inputs[0].In.(sim.Crash).Downtime; d != 1 {
		t.Fatalf("downtime shrunk to %d, want 1", d)
	}
}
