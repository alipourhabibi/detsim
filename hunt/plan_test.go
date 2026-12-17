package hunt

import (
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
	"github.com/alipourhabibi/detsim/trace"
)

func TestPlanCloneIsIndependent(t *testing.T) {
	p := &Plan{Inputs: []Scheduled{
		{At: 10, In: sim.Crash{Machine: n(0), Downtime: 100}},
		{At: 20, In: sim.Heal{}},
	}}

	c := p.Clone()
	c.Inputs[0].At = 999

	if p.Inputs[0].At != 10 {
		t.Fatal("mutating the clone changed the original; Shrink would corrupt " +
			"the plan it is shrinking")
	}
	if c.Len() != p.Len() {
		t.Fatalf("clone has %d faults, original has %d", c.Len(), p.Len())
	}
}

// The plan is what a failing test prints, so every fault must be identifiable
// from the output alone.
func TestPlanStringNamesEveryFault(t *testing.T) {
	p := &Plan{Inputs: []Scheduled{
		{At: 10, In: sim.Crash{Machine: n(3), Downtime: 100}},
		{At: 20, In: sim.Partition{A: ids(0, 1), B: ids(2, 3)}},
		{At: 30, In: sim.Heal{}},
	}}

	out := p.String()
	for _, want := range []string{"t=10", "t=20", "t=30"} {
		if !strings.Contains(out, want) {
			t.Errorf("plan output is missing %q:\n%s", want, out)
		}
	}
	if lines := strings.Count(strings.TrimSpace(out), "\n") + 1; lines != 3 {
		t.Errorf("plan printed %d lines, want 3:\n%s", lines, out)
	}
}

func TestPlanApplySchedulesEverything(t *testing.T) {
	p := &Plan{Inputs: []Scheduled{
		{At: 100, In: sim.Crash{Machine: n(0), Downtime: 50}},
		{At: 300, In: sim.Pause{Machine: n(1), Duration: 50}},
	}}

	cfg := testConfig(1)
	rec := trace.NewRecorder(trace.KeepAll)
	cfg.Observers = []sim.Observer{rec}
	s := newSim(cfg, ids(0, 1), noop)
	p.Apply(s)

	if err := s.RunUntil(1000); err != nil {
		t.Fatal(err)
	}

	// Each planned fault must appear at its planned instant. Counting all
	// input records would be wrong: a pause schedules its own resume, and a
	// crash with downtime schedules its own restart.
	for _, want := range p.Inputs {
		found := false
		for _, r := range rec.Records() {
			if r.Kind != sim.RecInput {
				continue
			}
			if r.At == want.At && r.Name == want.In.String() {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("planned fault %v at t=%d never reached the queue",
				want.In, want.At)
		}
	}
}

// isolated nodes count toward MaxDown like crashed ones, until a heal-all
func TestGeneratePlanMaxDownCountsIsolate(t *testing.T) {
	cfg := PlanConfig{
		Until: 20_000, MeanGap: 20, MaxDown: 1, MaxDowntime: 2000,
		Weights: Weights{Crash: 1, Isolate: 1},
	}
	nodes := ids(0, 1, 2, 3, 4)
	for seed := uint64(1); seed < 20; seed++ {
		p := GeneratePlan(cfg, nodes, seed, sim.NewStream(seed, sim.StreamFault))
		downUntil := map[sys.Addr]sim.Time{}
		isolated := map[sys.Addr]bool{}
		for _, f := range p.Inputs {
			for id, until := range downUntil {
				if until <= f.At {
					delete(downUntil, id)
				}
			}
			switch x := f.In.(type) {
			case sim.Crash:
				downUntil[x.Machine] = f.At.Add(x.Downtime)
			case sim.Isolate:
				isolated[x.Machine] = true
			case sim.Heal:
				clear(isolated)
			}
			out := map[sys.Addr]bool{}
			for id := range downUntil {
				out[id] = true
			}
			for id := range isolated {
				out[id] = true
			}
			if len(out) > cfg.MaxDown {
				t.Fatalf("seed %d t=%d: %d nodes out, MaxDown is %d", seed, f.At, len(out), cfg.MaxDown)
			}
		}
	}
}

// WipeChance 0 means no wipes, as the doc says
func TestGeneratePlanWipeChanceZeroNeverWipes(t *testing.T) {
	cfg := PlanConfig{Until: 50_000, MeanGap: 20, MaxDown: 3, Weights: Weights{Crash: 1}}
	for seed := uint64(1); seed < 10; seed++ {
		p := GeneratePlan(cfg, ids(0, 1, 2, 3, 4), seed, sim.NewStream(seed, sim.StreamFault))
		for _, f := range p.Inputs {
			if _, ok := f.In.(sim.VolumeWipe); ok {
				t.Fatalf("seed %d: wipe at t=%d with WipeChance 0", seed, f.At)
			}
		}
	}
}

// WipeChance N is 1 in N, not 1 in N+1: with N=1 every crash wipes
func TestGeneratePlanWipeChanceOneAlwaysWipes(t *testing.T) {
	cfg := PlanConfig{Until: 5_000, MeanGap: 20, MaxDown: 3, WipeChance: 1, Weights: Weights{Crash: 1}}
	p := GeneratePlan(cfg, ids(0, 1, 2, 3, 4), 1, sim.NewStream(1, sim.StreamFault))
	for i, f := range p.Inputs {
		c, ok := f.In.(sim.Crash)
		if !ok {
			continue
		}
		w, ok := p.Inputs[i+1].In.(sim.VolumeWipe)
		if !ok || w.Name != string(c.Machine) || p.Inputs[i+1].At != f.At {
			t.Fatalf("crash at t=%d did not wipe with WipeChance 1", f.At)
		}
	}
}
