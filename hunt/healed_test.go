package hunt

import (
	"testing"

	"github.com/alipourhabibi/detsim/sim"
)

// RunHealed repairs through inputs, not by changing state directly, so every
// repair lands in the records and the hash like any other input.
func TestRunHealedRepairsEverythingWithInputs(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1, 2), noop)
	s.Submit(1, sim.Crash{Machine: n(0)})                    // stays down
	s.Submit(1, sim.Pause{Machine: n(1), Duration: 100_000}) // effectively forever
	s.Submit(1, sim.Partition{A: ids(0), B: ids(1, 2)})
	if err := s.RunUntil(10); err != nil {
		t.Fatal(err)
	}
	before, logged := s.Hash(), len(s.Inputs())

	if err := RunHealed(s, 1000); err != nil {
		t.Fatal(err)
	}
	for _, id := range s.Machines() {
		if got := s.Status(id); got != sim.Healthy {
			t.Errorf("%s is %v after RunHealed, want Healthy", id, got)
		}
	}
	// cancel, quiesce, a restart and a resume
	if got := len(s.Inputs()) - logged; got != 4 {
		t.Errorf("RunHealed submitted %d inputs, want 4", got)
	}
	if s.Hash() == before {
		t.Error("RunHealed did not fold its repairs into the hash")
	}
}

// an input planned after the run horizon must not fire in the healed phase
func TestRunHealedCancelsPlannedInputs(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	s.Submit(7000, sim.Crash{Machine: n(0)}) // 0 downtime: stays down
	if err := s.RunUntil(5000); err != nil {
		t.Fatal(err)
	}
	if err := RunHealed(s, 5000); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != sim.Healthy {
		t.Fatalf("n0 is %v after RunHealed, want Healthy", got)
	}
}
