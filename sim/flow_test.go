package sim

import (
	"slices"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

// arrivals maps each message body to when it was handled.
func arrivals(s *Sim) map[string]Time {
	out := map[string]Time{}
	for _, r := range recs(s).filter(isDelivery) {
		out[string(r.Data)] = r.At
	}
	return out
}

func sendAt(at Duration, to sys.Addr, body string) script {
	return script{
		start: func(c sys.Ctx) { c.SetTimer("go", at) },
		timer: func(c sys.Ctx, _ string) { c.Send(to, []byte(body)) },
	}
}

func linked(links []Link, progs Programs, machines ...Boot) *Sim {
	cfg := testConfig(1)
	cfg.Loader = progs
	s := New(cfg.Config)
	for _, l := range links {
		s.Submit(0, l)
	}
	for _, b := range machines {
		s.Submit(0, b)
	}
	return s
}

func constLink(from, to string, d Duration) Link {
	return Link{From: from, To: to, Config: LinkConfig{Delay: DelaySpec{Base: d}}}
}

// Two links with two delays.
func TestLinksHaveTheirOwnDelay(t *testing.T) {
	s := linked([]Link{constLink("n0", "n1", 10), constLink("n0", "n2", 50)}, Programs{
		"src": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Send("n1", []byte("to n1"))
				c.Send("n2", []byte("to n2"))
			}}
		},
		"sink": func([]byte) sys.Program { return script{} },
	}, Boot{Name: "n0", Image: "src"}, Boot{Name: "n1", Image: "sink"}, Boot{Name: "n2", Image: "sink"})
	run(t, s, 100)
	got := arrivals(s)
	if got["to n1"] != 10 || got["to n2"] != 50 {
		t.Fatalf("arrivals %v, want to n1 at 10 and to n2 at 50", got)
	}
}

// A label rule covers every pair it matches, and a later rule beats an
// earlier one.
func TestLabelRulesAndLastMatchWins(t *testing.T) {
	A, B := map[string]string{"dc": "A"}, map[string]string{"dc": "B"}
	s := linked([]Link{
		constLink("*", "*", 1),
		constLink("dc=A", "dc=B", 40),
		constLink("a2", "b2", 7), // later, so it wins for this one pair
	}, Programs{
		"a1": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Send("b1", []byte("a1-b1"))
				c.Send("b2", []byte("a1-b2"))
				c.Send("a2", []byte("a1-a2"))
			}}
		},
		"a2":   func([]byte) sys.Program { return script{start: func(c sys.Ctx) { c.Send("b2", []byte("a2-b2")) }} },
		"sink": func([]byte) sys.Program { return script{} },
	}, Boot{Name: "a1", Image: "a1", Labels: A}, Boot{Name: "a2", Image: "a2", Labels: A},
		Boot{Name: "b1", Image: "sink", Labels: B}, Boot{Name: "b2", Image: "sink", Labels: B})
	run(t, s, 100)
	got := arrivals(s)
	want := map[string]Time{"a1-b1": 40, "a1-b2": 40, "a1-a2": 1, "a2-b2": 7}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s arrived at %d, want %d", k, got[k], v)
		}
	}
}

// Degrade, then Heal: each link has its own base again, not a shared
// default.
func TestHealGivesEachLinkItsOwnBase(t *testing.T) {
	s := linked([]Link{
		{From: "n0", To: "n1", Config: LinkConfig{LossPPM: 10, Reorder: true}},
		{From: "n1", To: "n0", Config: LinkConfig{DupPPM: 20}},
	}, Programs{"x": func([]byte) sys.Program { return script{} }},
		Boot{Name: "n0", Image: "x"}, Boot{Name: "n1", Image: "x"})
	run(t, s, 1)
	s.Submit(2, Degrade{From: "*", To: "*", Loss: new(uint32(500_000)), Dup: new(uint32(500_000)), Reorder: new(false)})
	run(t, s, 3)
	if c := s.network.config("n0", "n1"); c.LossPPM != 500_000 || c.Reorder {
		t.Fatalf("degraded n0->n1 is %+v", c)
	}
	s.Submit(4, Heal{})
	run(t, s, 5)
	if c := s.network.config("n0", "n1"); c.LossPPM != 10 || c.DupPPM != 0 || !c.Reorder {
		t.Errorf("healed n0->n1 is %+v, want its own base", c)
	}
	if c := s.network.config("n1", "n0"); c.LossPPM != 0 || c.DupPPM != 20 || c.Reorder {
		t.Errorf("healed n1->n0 is %+v, want its own base", c)
	}
}

// FIFO holds per flow, and two flows on one link don't order each other.
func TestFIFOPerFlow(t *testing.T) {
	s := linked([]Link{constLink("*", "*", 100)}, Programs{
		"a": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Spawn(sys.SpawnSpec{Image: "one"})
				c.Spawn(sys.SpawnSpec{Image: "two"})
			}}
		},
		"one":  func([]byte) sys.Program { return sendAt(1, "b", "one-1") },
		"two":  func([]byte) sys.Program { return sendAt(3, "b", "two-1") },
		"sink": func([]byte) sys.Program { return script{} },
	}, Boot{Name: "a", Image: "a"}, Boot{Name: "b", Image: "sink"})
	run(t, s, 2)
	// the link gets fast after one's first message
	s.network.bases = append(s.network.bases, constLink("*", "*", 5))
	// one sends again on its flow, which is still waiting for 101
	one := s.byAddr["a/one#1"]
	s.send(one.addr, one.ident, "b", []byte("one-2"))
	run(t, s, 200)

	got := arrivals(s)
	if got["two-1"] != 8 {
		t.Errorf("two-1 at %d, want 8: another flow's slow message must not hold it", got["two-1"])
	}
	if got["one-2"] != 102 {
		t.Errorf("one-2 at %d, want 102: right after one-1 on its own flow", got["one-2"])
	}
	if got["one-1"] != 101 {
		t.Errorf("one-1 at %d, want 101", got["one-1"])
	}
}

// Reset drops what is in flight in both directions.
func TestResetDropsBothWays(t *testing.T) {
	s := linked([]Link{constLink("*", "*", 50)}, Programs{
		"a": func([]byte) sys.Program { return sendAt(1, "b", "a-b") },
		"b": func([]byte) sys.Program { return sendAt(1, "a", "b-a") },
	}, Boot{Name: "a", Image: "a"}, Boot{Name: "b", Image: "b"})
	s.Submit(10, Reset{A: "a", B: "b"})
	run(t, s, 200)
	if got := droppedFor(s, "connection reset"); got != 2 {
		t.Fatalf("%d messages dropped by the reset, want 2", got)
	}
}

// Removing a Partition between two other machines doesn't change a single
// delay on a flow it never touched: every message draws from its own stream.
func TestUnrelatedPartitionKeepsDelays(t *testing.T) {
	net := LinkConfig{Delay: DelaySpec{Kind: DelayUniform, Base: 1, Spread: 30}, LossPPM: 100_000, DupPPM: 100_000}
	delays := func(partition bool) []string {
		cfg := testConfig(4)
		cfg.net = &net
		s := treeSim(cfg, Programs{
			"a": func([]byte) sys.Program { return chatty{peer: "b"} },
			"b": func([]byte) sys.Program { return chatty{peer: "a"} },
			"c": func([]byte) sys.Program { return chatty{peer: "d"} },
			"d": func([]byte) sys.Program { return chatty{peer: "c"} },
		}, "a", "b", "c", "d")
		if partition {
			s.Submit(50, Partition{A: []sys.Addr{"c"}, B: []sys.Addr{"d"}})
		}
		run(t, s, 400)
		var out []string
		for _, r := range recs(s).all {
			if (r.Kind == RecHandled && r.Name == "message" || r.Kind == RecDropped || r.Kind == RecDuplicated) &&
				(r.Proc == "a@1" || r.Proc == "b@1" || r.Peer == "a@1" || r.Peer == "b@1") {
				r.N, r.Event, r.Parent = 0, 0, 0
				out = append(out, r.String())
			}
		}
		return out
	}
	with, without := delays(true), delays(false)
	if len(with) == 0 || !slices.Equal(with, without) {
		t.Fatalf("a partition between c and d changed a and b's messages: %d vs %d records", len(with), len(without))
	}
}
