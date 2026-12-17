package hunt

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sim"
)

// Every fault kind must come back from the file the same as it went in.
func TestCorpusKeepsThePlan(t *testing.T) {
	plan := &Plan{
		Faults: []Scheduled{
			{10, sim.NewCrashFault(n(2), true, 150)},
			{20, sim.NewPauseFault(n(1), 40)},
			{30, sim.NewRestartFault(n(2))},
			{40, sim.ResumeFault{Node: n(1), Token: 3}},
			{50, sim.NewPartitionFault(ids(0, 1), ids(2, 3))},
			{60, sim.NewIsolateFault(n(3))},
			{70, sim.NewHealFault(0)},
			{80, sim.NewHealFault(4)},
			{90, sim.NewDropLinkFault(n(0), n(1), 183_456)},
			{100, sim.NewDuplicateLinkFault(n(1), n(0), 7)},
			{110, sim.NewResetConnectionFault(n(0), n(2))},
			{120, sim.BlockLinkFault{From: n(2), To: n(0)}},
			{130, sim.QuiesceFault{}},
		},
		Buggify: []string{"lockserver/skip-sync"},
	}

	var buf bytes.Buffer
	err := SaveCorpus(&buf, "test", []SeedEntry{{Seed: 7, Reason: "boom", Plan: plan}})
	if err != nil {
		t.Fatal(err)
	}

	got, err := LoadCorpus(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Seed != 7 || got[0].Plan == nil {
		t.Fatalf("loaded %+v", got)
	}
	if got[0].Plan.String() != plan.String() {
		t.Fatalf("plan changed on the way through:\nwas:\n%s\nnow:\n%s", plan, got[0].Plan)
	}
	for i, f := range got[0].Plan.Faults {
		if !f.Fault.Equal(plan.Faults[i].Fault) {
			t.Errorf("fault %d: got %v, want %v", i, f.Fault, plan.Faults[i].Fault)
		}
	}
}

// a plan that shrank to nothing must load back as an empty plan, not as nil,
// or the rerun draws the whole random plan from the seed again
func TestCorpusKeepsEmptyPlan(t *testing.T) {
	var buf bytes.Buffer
	if err := SaveCorpus(&buf, "", []SeedEntry{{Seed: 3, Reason: "x", Plan: &Plan{}}}); err != nil {
		t.Fatal(err)
	}
	got, err := LoadCorpus(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Plan == nil {
		t.Fatalf("empty plan loaded back as %+v, want a non-nil empty plan", got)
	}
	if got[0].Plan.Len() != 0 || got[0].Plan.BuggifyLen() != 0 {
		t.Fatalf("empty plan loaded back with %d faults, %d buggify",
			got[0].Plan.Len(), got[0].Plan.BuggifyLen())
	}
}

// A corpus for another engine version means other runs, so it does not load.
func TestCorpusStoresEngineVersion(t *testing.T) {
	var b strings.Builder
	if err := SaveCorpus(&b, "", []SeedEntry{{Seed: 7, Reason: "x"}}); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("version %d engine %d\n", corpusVersion, sim.Version)
	if !strings.HasPrefix(b.String(), want) {
		t.Fatalf("corpus starts %q, want %q", b.String(), want)
	}
	other := strings.Replace(b.String(), want, fmt.Sprintf("version %d engine %d\n", corpusVersion, sim.Version+1), 1)
	if _, err := LoadCorpus(strings.NewReader(other)); !errors.Is(err, ErrCorpusVersion) {
		t.Fatalf("loading another engine's corpus gave %v, want ErrCorpusVersion", err)
	}
}
