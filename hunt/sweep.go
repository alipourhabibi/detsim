package hunt

import (
	"cmp"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"

	"github.com/alipourhabibi/detsim/sim"
)

var ErrNotReproduced = errors.New("sim: failure did not reproduce")

// Failure is a seed that failed, with everything needed to reproduce it.
type Failure[T any] struct {
	Seed uint64
	Plan *Plan
	Err  error
	Sim  *sim.Sim // run again with record true, for a trace
	Ctx  T
}

func (f *Failure[T]) String() string {
	return fmt.Sprintf("seed %d failed after %d events: %v\n\nplan:\n%s",
		f.Seed, f.Sim.EventCount(), f.Err, f.Plan)
}

// Sweep runs seeds across all cores and returns the lowest failing seed, plus
// every seed that failed.
//
// Lowest, not first: with several workers, "first" is whichever core finished,
// so the same sweep would give a different answer each run. The full list is
// for the saving the failed one.
//
// build must return a Sim that is not started. Sweep starts it, so the caller
// cannot get the order wrong: the plan is applied before Start. record is false
// while sweeping: only pass or fail matters there, so build should attach no
// recorder. The lowest failing seed runs once more with record true, so
// Failure.Sim and Failure.Ctx have the whole story.
func Sweep[T any](
	from uint64,
	to uint64,
	gen func(seed uint64, r sim.Rand) *Plan,
	build func(seed uint64, record bool) (*sim.Sim, T),
	check func(s *sim.Sim, ctx T) error,
) (*Failure[T], []SeedFailure) {

	if to <= from {
		return nil, nil
	}

	workers := min(uint64(runtime.GOMAXPROCS(0)), to-from)

	seeds := make(chan uint64)
	fails := make(chan *Failure[T])

	go func() {
		defer close(seeds)
		for seed := from; seed < to; seed++ {
			seeds <- seed
		}
	}()

	var wg sync.WaitGroup
	wg.Add(int(workers))

	for range workers {
		go func() {
			defer wg.Done()
			for seed := range seeds {
				r := sim.NewStream(seed, sim.StreamFault)
				plan := gen(seed, r)
				s, ctx := build(seed, false)
				plan.Apply(s)
				s.Start()
				if err := check(s, ctx); err != nil {
					fails <- &Failure[T]{
						Seed: seed,
						Plan: plan,
						Err:  err,
						Sim:  s,
						Ctx:  ctx,
					}
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(fails)
	}()

	var best *Failure[T]
	var allSeeds []SeedFailure // sized by failures, not by the seed range
	for f := range fails {
		allSeeds = append(allSeeds, SeedFailure{
			Seed: f.Seed,
			Err:  f.Err,
			Plan: f.Plan,
		})
		if best == nil || f.Seed < best.Seed {
			best = f
		}
	}

	// workers finish in any order
	slices.SortFunc(allSeeds, func(a, b SeedFailure) int {
		return cmp.Compare(a.Seed, b.Seed)
	})

	if best != nil {
		// Again, with the trace kept, for the report.
		best.Sim, best.Ctx = build(best.Seed, true)
		best.Plan.Apply(best.Sim)
		best.Sim.Start()
		if err := check(best.Sim, best.Ctx); err != nil {
			best.Err = err
		} else {
			// Same seed and plan, different result: the run is not
			// deterministic, and best.Sim is a run that passed.
			best.Err = fmt.Errorf("%w: seed %d failed in the sweep with %v, passed on the rerun",
				ErrNotReproduced, best.Seed, best.Err)
		}
	}
	return best, allSeeds
}
