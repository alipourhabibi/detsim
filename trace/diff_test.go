package trace

import (
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/harness/pingpong"
	"github.com/alipourhabibi/detsim/sim"
)

// run plays ping-pong for seed, with obs watching.
func run(t *testing.T, seed uint64, obs ...sim.Observer) *sim.Sim {
	t.Helper()
	s := pingpong.NewPingPong(sim.Config{
		Seed:          seed,
		MaxEvents:     100_000,
		HashState:     true,
		StateRecs:     true,
		Observers:     obs,
		NetworkConfig: sim.NetworkConfig{Delay: sim.DelaySpec{Kind: sim.DelayUniform, Spread: 20 * sim.Millisecond}},
	}, 0, 1, 50)
	s.Start()
	if err := s.RunUntilQuiescent(); err != nil {
		t.Fatal(err)
	}
	return s
}

// The hash is the kernel's: attaching a recorder never changes a run.
func TestRecorderDoesNotChangeHash(t *testing.T) {
	bare := run(t, 3)
	watched := run(t, 3, NewRecorder(KeepAll), NewRecorder(16))
	if bare.Hash() != watched.Hash() {
		t.Fatalf("hash %x with no observers, %x with recorders", bare.Hash(), watched.Hash())
	}
}

func TestFirstDivergenceFindsFirstDifference(t *testing.T) {
	a, b, same := NewRecorder(KeepAll), NewRecorder(KeepAll), NewRecorder(KeepAll)
	run(t, 1, a)
	run(t, 2, b)
	run(t, 1, same)

	if d := FirstDivergence(a, same); d != nil {
		t.Fatalf("same seed diverged at %d: %v vs %v", d.Index, d.A, d.B)
	}
	d := FirstDivergence(a, b)
	if d == nil {
		t.Fatal("seeds 1 and 2 did not diverge")
	}
	ha, hb := hashed(a.Records()), hashed(b.Records())
	for i := range d.Index {
		if !recordsEqual(ha[i], hb[i]) {
			t.Fatalf("records differ at %d, before the reported %d", i, d.Index)
		}
	}
	if recordsEqual(d.A, d.B) {
		t.Fatalf("reported records are equal: %v", d.A)
	}
	var out strings.Builder
	if err := d.Report(&out, 3); err != nil || !strings.Contains(out.String(), "diverging record") {
		t.Fatalf("report %q, %v", out.String(), err)
	}
}

// notes are outside the hash, so a run that gained one has not diverged
func TestFirstDivergenceIgnoresNotes(t *testing.T) {
	a, b := NewRecorder(KeepAll), NewRecorder(KeepAll)
	w := sim.Record{At: 5, Kind: sim.RecWrite, Proc: "n0@1", Name: "data/a"}
	a.Observe(w)
	b.Observe(sim.Record{At: 5, Kind: sim.RecNote, Proc: "n0@1", Name: "hello"})
	b.Observe(w)
	if d := FirstDivergence(a, b); d != nil {
		t.Fatalf("a note made the runs diverge at %d", d.Index)
	}
}

// two writes of different keys at the same time are not equal
func TestFirstDivergenceComparesNames(t *testing.T) {
	a, b := NewRecorder(KeepAll), NewRecorder(KeepAll)
	a.Observe(sim.Record{At: 5, Kind: sim.RecWrite, Proc: "n0@1", Name: "data/a"})
	b.Observe(sim.Record{At: 5, Kind: sim.RecWrite, Proc: "n0@1", Name: "data/b"})
	if FirstDivergence(a, b) == nil {
		t.Fatal("write a and write b look the same")
	}
}
