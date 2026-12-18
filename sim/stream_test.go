package sim

import (
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

func TestStreamsAreIndependent(t *testing.T) {
	delays := func(withExtraFault bool) []Time {
		cfg := testConfig(5)
		cfg.net = &LinkConfig{
			Delay: DelaySpec{Kind: DelayUniform, Base: 10, Spread: 50},
		}
		s := newSim(cfg, ids(0, 1),
			func(id sys.Addr) sys.Program {
				if id == n(0) {
					return &pingOnTimer{peer: n(1)}
				}
				return noopProgram{}
			})
		start(s)

		if withExtraFault {
			// Consumes the fault stream. Must not move the delay stream.
			s.Submit(1, Pause{Machine: n(1), Duration: 1})
		}
		if err := s.RunUntil(200); err != nil {
			t.Fatal(err)
		}

		var out []Time
		for _, e := range recs(s).filter(isDelivery) {
			out = append(out, e.At)
		}
		return out
	}

	a, b := delays(false), delays(true)
	n := min(len(a), len(b))
	if n == 0 {
		t.Fatal("no deliveries recorded")
	}
	// The pause changes which deliveries happen, so compare only the arrival
	// times drawn before it takes effect.
	for i := range min(n, 3) {
		if a[i] != b[i] {
			t.Fatalf("delivery %d at t=%d without the fault, t=%d with it; "+
				"the fault stream is shifting the delay stream", i, a[i], b[i])
		}
	}
}

// A message's stream is a function of the seed, the flow and its number
// only. Changing any of them changes it.
func TestMessageStreamID(t *testing.T) {
	a := messageStreamID("n0@1", "n1@1", 1)
	if a != messageStreamID("n0@1", "n1@1", 1) {
		t.Fatal("the same message got two ids")
	}
	for _, b := range []uint64{
		messageStreamID("n0@1", "n1@1", 2),
		messageStreamID("n1@1", "n0@1", 1),
		messageStreamID("n0@2", "n1@1", 1),
		messageStreamID("n0@1n", "1@1", 1),
	} {
		if a == b {
			t.Fatal("two messages share a stream id")
		}
	}
}

// State folding walks nodes in sorted order, not map order. Map order would
// differ between runs and the hash would be useless.
func TestStateFoldOrderIsStable(t *testing.T) {
	run := func() uint64 {
		cfg := testConfig(13)
		cfg.HashState = true
		s := newSim(cfg, ids(9, 3, 7, 1),
			func(id sys.Addr) sys.Program {
				peer := n(1)
				if id == n(1) {
					peer = n(3)
				}
				return &pingOnTimer{peer: peer}
			})
		start(s)
		if err := s.RunUntil(200); err != nil {
			t.Fatal(err)
		}
		return s.Hash()
	}

	runA := run()
	runB := run()

	if runA != runB {
		t.Fatal("state hash differs across identical runs; node iteration is " +
			"not deterministic")
	}
}
