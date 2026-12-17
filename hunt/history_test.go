package hunt

import (
	"testing"

	"github.com/alipourhabibi/detsim/sim"
)

func TestReadingTheHistoryDoesNotCloseIt(t *testing.T) {
	h := NewHistory()
	h.Invoke(10, n(1), "write", 7)

	if got := h.Ops()[0].Outcome; got != Unknown {
		t.Fatalf("an operation still waiting reads %v, want unknown", got)
	}

	h.Complete(20, n(1), 7)

	ops := h.Ops()
	if len(ops) != 1 {
		t.Fatalf("expected 1 op, got %d", len(ops))
	}
	if ops[0].Outcome != Ok {
		t.Fatalf("the answer arrived at t=20 but the history says %v", ops[0].Outcome)
	}
	if ops[0].Returned != 20 {
		t.Fatalf("returned at %d, want 20", ops[0].Returned)
	}
}

// Counts reports the real state, so a harness can still see what is in flight.
func TestCountsReportsOpenOperations(t *testing.T) {
	h := NewHistory()
	h.Invoke(10, n(1), "write", 7)

	if ok, unknown, open := h.Counts(); ok != 0 || unknown != 0 || open != 1 {
		t.Fatalf("counts = ok %d, unknown %d, open %d; want 0, 0, 1", ok, unknown, open)
	}
}

func TestRunModesDoNotEndTheHistory(t *testing.T) {
	cases := []struct {
		name string
		run  func(*sim.Sim) error
	}{
		{"RunUntil", func(s *sim.Sim) error { return s.RunUntil(50) }},
		{"RunUntilQuiescent", func(s *sim.Sim) error { return s.RunUntilQuiescent() }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := NewHistory()
			cfg := testConfig(1)
			cfg.Observers = []sim.Observer{h}
			s := sim.New(cfg, ids(0, 1), noop)
			s.Start()

			h.Invoke(s.Now(), n(0), "write", 1)

			if err := tc.run(s); err != nil {
				t.Fatal(err)
			}

			// Phase two: the reply the client was waiting for.
			h.Complete(s.Now(), n(0), 1)

			ops := h.Ops()
			if len(ops) != 1 {
				t.Fatalf("expected 1 op, got %d", len(ops))
			}
			if ops[0].Outcome != Ok {
				t.Fatalf("op was answered after the phase boundary but reads %v; "+
					"the run mode closed the history", ops[0].Outcome)
			}
		})
	}
}

// c1's short span sits between c1's long one and c2's, so comparing only
// neighbours misses that c1[0,100) and c2[50,60) overlap
func TestOverlappingLooksPastNeighbours(t *testing.T) {
	spans := []Span{
		{Client: n(1), From: 0, To: 100},
		{Client: n(1), From: 10, To: 20},
		{Client: n(2), From: 50, To: 60},
	}
	a, b, ok := Overlapping(spans)
	if !ok {
		t.Fatal("missed c1[0,100) and c2[50,60)")
	}
	if a.Client != n(1) || a.To != 100 || b.Client != n(2) {
		t.Fatalf("got %+v and %+v", a, b)
	}
}

// a client that crashes while holding is not holding anymore, so its window
// ends at the crash, not at the end of the run
func TestCrashEndsSpan(t *testing.T) {
	h := NewHistory()
	h.Invoke(10, n(1), "acquire", 1)
	h.Complete(20, n(1), 1)
	h.abandonClient(n(1), 50)
	spans := h.Spans("acquire", "release", 1000)
	if len(spans) != 1 || spans[0].To != 50 {
		t.Fatalf("got %+v, want one span ending at the crash, t=50", spans)
	}
}

// a span closed exactly at the end of the run is closed, not left open
func TestSpanClosedAtEndIsNotUnclosed(t *testing.T) {
	h := NewHistory()
	h.Invoke(10, n(1), "acquire", 1)
	h.Complete(20, n(1), 1)
	h.Invoke(100, n(1), "release", 2)
	if open := Unclosed(h.Spans("acquire", "release", 100)); len(open) != 0 {
		t.Fatalf("span released at the last instant reported as unclosed: %+v", open)
	}
}
