package hunt

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sim"
)

// Every fault kind must come back from the file the same as it went in.
func TestCorpusKeepsThePlan(t *testing.T) {
	plan := &Plan{
		Inputs: []Scheduled{
			{10, sim.Crash{Machine: n(2), Downtime: 150}},
			{10, sim.VolumeWipe{Name: "n2"}},
			{20, sim.Pause{Machine: n(1), Duration: 40}},
			{30, sim.Restart{Machine: n(2)}},
			{40, sim.Resume{Machine: n(1)}},
			{50, sim.Partition{A: ids(0, 1), B: ids(2, 3)}},
			{60, sim.Isolate{Machine: n(3)}},
			{70, sim.Heal{}},
			{80, sim.Heal{Rule: 4}},
			{90, sim.Degrade{From: "n0", To: "n1", Loss: new(uint32(183_456))}},
			{100, sim.Degrade{From: "n1", To: "n0", Dup: new(uint32(7)), Reorder: new(true)}},
			{110, sim.Reset{A: n(0), B: n(2)}},
			{120, sim.Block{From: ids(2), To: ids(0)}},
			{130, sim.Quiesce{}},
			{140, sim.Send{To: n(1), Data: []byte("hi")}},
		},
		Buggify: []string{"lockserver/skip-sync"},
		Skew:    []Skew{{n(0), -40}, {n(1), 7}},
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
	if !reflect.DeepEqual(got[0].Plan, plan) {
		t.Errorf("plan changed on the way through:\nwas: %+v\nnow: %+v", plan, got[0].Plan)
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
