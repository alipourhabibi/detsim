package sim

import (
	"errors"
	"github.com/alipourhabibi/detsim/sys"
	"sync"
	"testing"
)

var fakeErr = errors.New("fake failure")

func trivialBuild(seed uint64) (*Sim, uint64) {
	return New(testConfig(seed), ids(0, 1), noop), seed
}

// A build whose nodes produce events, so the plan has something to hit.
func realBuild(seed uint64) (*Sim, uint64) {
	s := New(testConfig(seed), ids(0, 1),
		func(id sys.Addr) sys.Program { return &pingOnTimer{peer: other(id)} })
	return s, seed
}

func emptyPlan(uint64, Rand) *Plan {
	return &Plan{}
}

func TestSweepReportsLowestFailingSeed(t *testing.T) {
	failing := map[uint64]bool{7: true, 12: true, 40: true}

	check := func(_ *Sim, seed uint64) error {
		if failing[seed] {
			return fakeErr
		}
		return nil
	}

	f, _ := Sweep(1, 100, emptyPlan, trivialBuild, check)
	if f == nil {
		t.Fatal("Sweep found no failure")
	}
	if f.Seed != 7 {
		t.Fatalf("Sweep reported seed %d, want 7 (the lowest failing seed)", f.Seed)
	}
}

func TestSweepReturnsEveryFailingSeed(t *testing.T) {
	failing := map[uint64]bool{7: true, 12: true, 40: true}

	check := func(_ *Sim, seed uint64) error {
		if failing[seed] {
			return fakeErr
		}
		return nil
	}

	_, all := Sweep(1, 100, emptyPlan, trivialBuild, check)
	if len(all) != len(failing) {
		t.Fatalf("got %d failures, want %d", len(all), len(failing))
	}
	for _, sf := range all {
		if !failing[sf.Seed] {
			t.Errorf("seed %d reported as failing but should have passed", sf.Seed)
		}
		if !errors.Is(sf.Err, fakeErr) {
			t.Errorf("seed %d carries %v, want the check's error", sf.Seed, sf.Err)
		}
	}
}

func TestSweepReturnsNilWhenNothingFails(t *testing.T) {
	check := func(*Sim, uint64) error { return nil }

	f, all := Sweep(1, 100, emptyPlan, trivialBuild, check)
	if f != nil {
		t.Fatalf("Sweep reported a failure at seed %d with no failures", f.Seed)
	}
	if len(all) != 0 {
		t.Fatalf("Sweep returned %d failures with none", len(all))
	}
}

func TestSweepFailureIsReproducible(t *testing.T) {
	gen := func(seed uint64, r Rand) *Plan {
		return GeneratePlan(testPlanConfig(), ids(0, 1), seed, r)
	}

	check := func(s *Sim, seed uint64) error {
		if err := s.RunUntil(1000); err != nil {
			return err
		}
		if seed == 3 {
			return fakeErr
		}
		return nil
	}

	f, _ := Sweep(1, 10, gen, realBuild, check)
	if f == nil {
		t.Fatal("Sweep found no failure")
	}
	if f.Seed != 3 {
		t.Fatalf("reported seed %d, want 3", f.Seed)
	}
	if f.Plan == nil {
		t.Fatal("failure carries no plan; it cannot be replayed")
	}
	if f.Sim == nil || f.Sim.Trace().Len() == 0 {
		t.Fatal("failure carries no trace; the run cannot be inspected")
	}
	if f.Ctx != 3 {
		t.Fatalf("failure carries context %d, want the failing seed", f.Ctx)
	}
	if !errors.Is(f.Err, fakeErr) {
		t.Fatalf("failure carries %v, want the check's error", f.Err)
	}
}

// The reported plan must be the plan gen produced for that seed. If they
// diverge, the reported plan does not reproduce the reported failure.
func TestSweepReportsGeneratedPlan(t *testing.T) {
	var generated *Plan

	gen := func(seed uint64, r Rand) *Plan {
		generated = GeneratePlan(testPlanConfig(), ids(0, 1), seed, r)
		return generated
	}

	f, _ := Sweep(1, 2, gen, trivialBuild, func(*Sim, uint64) error { return fakeErr })

	if f == nil || f.Plan != generated {
		t.Fatal("failure carries a different plan than gen produced")
	}
}

// No trace while sweeping, the whole trace for the failure it reports.
func TestSweepKeepsTraceOnlyForTheFailure(t *testing.T) {
	var kept []int
	var mu sync.Mutex

	check := func(s *Sim, seed uint64) error {
		if err := s.RunUntil(500); err != nil {
			return err
		}
		mu.Lock()
		kept = append(kept, s.Trace().Len())
		mu.Unlock()
		if seed == 3 {
			return fakeErr
		}
		return nil
	}
	gen := func(seed uint64, r Rand) *Plan {
		return GeneratePlan(testPlanConfig(), ids(0, 1), seed, r)
	}

	f, _ := Sweep(1, 6, gen, realBuild, check)

	for _, n := range kept[:5] { // the sweep runs; the last one is the report run
		if n != 0 {
			t.Fatalf("a sweep run kept %d trace entries, want 0", n)
		}
	}
	if f == nil || f.Sim.Trace().Len() == 0 {
		t.Fatal("the reported failure has no trace")
	}
}

// Two sweeps over the same range produce the same plans.
//
// Keyed by seed, not by position. gen runs on several goroutines, so the order
// it is called in changes between runs
func TestSweepIsDeterministic(t *testing.T) {
	collect := func() map[uint64]string {
		var mu sync.Mutex
		out := map[uint64]string{}

		gen := func(seed uint64, r Rand) *Plan {
			p := GeneratePlan(testPlanConfig(), ids(0, 1, 2), seed, r)

			mu.Lock()
			out[seed] = p.String()
			mu.Unlock()

			return p
		}

		Sweep(1, 20, gen, trivialBuild, func(*Sim, uint64) error { return nil })
		return out
	}

	a, b := collect(), collect()
	if len(a) != len(b) {
		t.Fatalf("sweeps generated %d and %d plans", len(a), len(b))
	}
	for seed, plan := range a {
		if b[seed] != plan {
			t.Fatalf("seed %d gave a different plan between identical sweeps", seed)
		}
	}
}

// workers finish in any order; the list must not
func TestSweepListIsSorted(t *testing.T) {
	check := func(_ *Sim, seed uint64) error {
		if seed%3 == 0 {
			return fakeErr
		}
		return nil
	}
	_, all := Sweep(1, 300, emptyPlan, trivialBuild, check)
	for i := 1; i < len(all); i++ {
		if all[i].Seed <= all[i-1].Seed {
			t.Fatalf("seeds out of order at %d: %d after %d", i, all[i].Seed, all[i-1].Seed)
		}
	}
}

// a failure that passes on the rerun is the nondeterminism signal, it must
// not come back looking like a normal failure
func TestSweepFlagsFailureThatDoesNotReproduce(t *testing.T) {
	var mu sync.Mutex
	calls := map[uint64]int{}
	check := func(_ *Sim, seed uint64) error {
		mu.Lock()
		defer mu.Unlock()
		calls[seed]++
		if seed == 5 && calls[seed] == 1 {
			return fakeErr // only the first time
		}
		return nil
	}
	f, _ := Sweep(1, 10, emptyPlan, trivialBuild, check)
	if f == nil {
		t.Fatal("Sweep lost the failure")
	}
	if !errors.Is(f.Err, ErrNotReproduced) {
		t.Fatalf("got %v, want ErrNotReproduced", f.Err)
	}
}
