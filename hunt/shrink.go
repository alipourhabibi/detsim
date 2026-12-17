package hunt

import (
	"slices"

	"github.com/alipourhabibi/detsim/sim"
)

// Shrink removes faults from a failing plan while stillFails holds.
//
// stillFails MUST use the same seed as the original failure. Otherwise it tests
// whether the failure reproduces at all, not whether a given fault mattered.
func Shrink(p *Plan, stillFails func(*Plan) bool) *Plan {
	if !stillFails(p) {
		panic("sim: Shrink called on a plan that does not fail")
	}

	best := p

	for i := len(best.Inputs) - 1; i >= 0; i-- {
		candidate := best.Clone()
		candidate.Inputs = slices.Delete(candidate.Inputs, i, i+1)
		if stillFails(candidate) {
			best = candidate
		}
	}

	for i := len(best.Buggify) - 1; i >= 0; i-- {
		candidate := best.Clone()
		candidate.Buggify = slices.Delete(candidate.Buggify, i, i+1)
		if stillFails(candidate) {
			best = candidate
		}
	}

	// Then make the numbers small, so downtime=487 reads as downtime=1.
	for i := range best.Inputs {
		for {
			f, ok := halve(best.Inputs[i].In)
			if !ok {
				break
			}
			candidate := best.Clone()
			candidate.Inputs[i].In = f
			if !stillFails(candidate) {
				break
			}
			best = candidate
		}
	}

	return best
}

// ShrinkToFixpoint repeats Shrink until a pass removes nothing. Catches faults
// that only became removable once something else was gone.
func ShrinkToFixpoint(p *Plan, stillFails func(*Plan) bool) *Plan {
	for {
		next := Shrink(p, stillFails)
		if next.Len() == p.Len() && next.BuggifyLen() == p.BuggifyLen() {
			return next
		}
		p = next
	}
}

// halve cuts the number in an input in half. false when it is already 1, or
// the input has no number.
func halve(in sim.Input) (sim.Input, bool) {
	switch in := in.(type) {
	case sim.Crash:
		if in.Downtime <= 1 { // 0 means stay down, that is not a smaller crash
			return nil, false
		}
		in.Downtime /= 2
		return in, true
	case sim.Pause:
		if in.Duration <= 1 {
			return nil, false
		}
		in.Duration /= 2
		return in, true
	case sim.Degrade:
		if in.Loss != nil && *in.Loss > 1 {
			half := *in.Loss / 2
			in.Loss = &half
			return in, true
		}
		if in.Dup != nil && *in.Dup > 1 {
			half := *in.Dup / 2
			in.Dup = &half
			return in, true
		}
	}
	return nil, false
}
