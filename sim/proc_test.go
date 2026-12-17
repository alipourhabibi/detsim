package sim

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

// script is a program made of functions, for tests about the process tree.
type script struct {
	start func(sys.Ctx)
	msg   func(sys.Ctx, sys.Addr, []byte)
	timer func(sys.Ctx, string)
	child func(sys.Ctx, sys.Addr, sys.Exit)
}

func (p script) OnStart(c sys.Ctx) {
	if p.start != nil {
		p.start(c)
	}
}

func (p script) OnMessage(c sys.Ctx, from sys.Addr, data []byte) {
	if p.msg != nil {
		p.msg(c, from, data)
	}
}

func (p script) OnTimer(c sys.Ctx, name string) {
	if p.timer != nil {
		p.timer(c, name)
	}
}

func (p script) OnChildExit(c sys.Ctx, child sys.Addr, e sys.Exit) {
	if p.child != nil {
		p.child(c, child, e)
	}
}

// treeSim boots machines with images from progs. Each machine boots the
// image named like it. The links are cfg's, or perfect and instant.
func treeSim(cfg tcfg, progs Programs, machines ...sys.Addr) *Sim {
	cfg.Loader = progs
	s := New(cfg.Config)
	net := LinkConfig{}
	if cfg.net != nil {
		net = *cfg.net
	}
	s.Submit(0, Link{From: "*", To: "*", Config: net})
	for _, m := range machines {
		s.Submit(0, Boot{Name: m, Image: string(m)})
	}
	return s
}

func run(t *testing.T, s *Sim, until Time) {
	t.Helper()
	if err := s.RunUntil(until); err != nil {
		t.Fatal(err)
	}
}

func kinds(s *Sim, k RecordKind) []Record {
	return recs(s).filter(func(r Record) bool { return r.Kind == k })
}

// Names three levels deep, counted per (parent, name).
func TestSpawnNames(t *testing.T) {
	var got []sys.Addr
	spawner := func(specs ...sys.SpawnSpec) func([]byte) sys.Program {
		return func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				for _, sp := range specs {
					got = append(got, c.Spawn(sp))
				}
			}}
		}
	}
	s := treeSim(testConfig(1), Programs{
		"server-1": spawner(sys.SpawnSpec{Image: "docker"}, sys.SpawnSpec{Image: "docker", Name: "inner"}, sys.SpawnSpec{Image: "docker"}),
		"docker":   spawner(sys.SpawnSpec{Image: "shop"}),
		"shop":     spawner(sys.SpawnSpec{Image: "x.y_z-1"}),
		"x.y_z-1":  spawner(),
	}, "server-1")
	run(t, s, 10)

	want := []sys.Addr{
		"server-1/docker#1", "server-1/inner#1", "server-1/docker#2",
		"server-1/docker#1/shop#1", "server-1/inner#1/shop#1", "server-1/docker#2/shop#1",
		"server-1/docker#1/shop#1/x.y_z-1#1", "server-1/inner#1/shop#1/x.y_z-1#1", "server-1/docker#2/shop#1/x.y_z-1#1",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("names\n%v\nwant\n%v", got, want)
	}
	var ident []string
	for _, r := range kinds(s, RecSpawned) {
		ident = append(ident, r.Proc)
	}
	if ident[3] != "server-1@1/docker#1/shop#1" {
		t.Fatalf("identity %s, want server-1@1/docker#1/shop#1", ident[3])
	}
}

// A bad name is a program fault inside the call.
func TestSpawnBadNameIsAFault(t *testing.T) {
	s := treeSim(testConfig(1), Programs{"n0": func([]byte) sys.Program {
		return script{start: func(c sys.Ctx) { c.Spawn(sys.SpawnSpec{Image: "Bad Image"}) }}
	}}, "n0")
	if err := s.RunUntil(10); !errors.Is(err, ErrProgramFault) {
		t.Fatalf("got %v, want ErrProgramFault", err)
	}
}

// Killing a parent kills its subtree, children first, siblings in spawn
// order. Only the top's parent is told.
func TestKillSubtreeOrder(t *testing.T) {
	var told []string
	leaf := func([]byte) sys.Program {
		return script{child: func(c sys.Ctx, a sys.Addr, e sys.Exit) { told = append(told, string(c.Self())) }}
	}
	s := treeSim(testConfig(1), Programs{
		"n0": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) {
					c.Spawn(sys.SpawnSpec{Image: "mid"})
					c.SetTimer("k", 6)
				},
				timer: func(c sys.Ctx, _ string) { c.Kill("n0/mid#1") },
				child: func(c sys.Ctx, a sys.Addr, e sys.Exit) {
					told = append(told, fmt.Sprintf("%s %s %s %d %s", c.Self(), a, e.Reason, e.Code, e.Detail))
				},
			}
		},
		"mid": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) {
					c.Spawn(sys.SpawnSpec{Image: "leaf"})
					c.Spawn(sys.SpawnSpec{Image: "leaf"})
				},
				child: func(c sys.Ctx, a sys.Addr, e sys.Exit) { told = append(told, "mid told") },
			}
		},
		"leaf": leaf,
	}, "n0")
	run(t, s, 20)

	var died []string
	for _, r := range kinds(s, RecExited) {
		died = append(died, r.Proc)
	}
	want := []string{"n0@1/mid#1/leaf#1", "n0@1/mid#1/leaf#2", "n0@1/mid#1"}
	if !slices.Equal(died, want) {
		t.Fatalf("death order %v, want %v", died, want)
	}
	if len(told) != 1 || told[0] != "n0 n0/mid#1 killed -1 by n0@1" {
		t.Fatalf("told %q, want only n0 about mid", told)
	}
}

// Every exit reason reaches the parent.
func TestExitReasonsReachParent(t *testing.T) {
	cfg := testConfig(1)
	cfg.OnFault = KillProcess
	got := map[string]sys.Exit{}
	s := treeSim(cfg, Programs{
		"n0": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) {
					c.Spawn(sys.SpawnSpec{Image: "exits"})
					c.Spawn(sys.SpawnSpec{Image: "sleeps"})
					c.Spawn(sys.SpawnSpec{Image: "panics"})
					c.Spawn(sys.SpawnSpec{Image: "nowhere"})
					c.SetTimer("kill", 5)
				},
				timer: func(c sys.Ctx, _ string) { c.Kill("n0/sleeps#1") },
				child: func(c sys.Ctx, a sys.Addr, e sys.Exit) { got[string(a)] = e },
			}
		},
		"exits": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) { c.Exit(3) }}
		},
		"sleeps": func([]byte) sys.Program { return script{} },
		"panics": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.SetTimer("never", 1) // thrown away with the faulting turn
				panic("boom")
			}}
		},
	}, "n0")
	run(t, s, 20)

	check := func(child string, reason sys.ExitReason, code int, detail string) {
		t.Helper()
		e, ok := got[child]
		if !ok || e.Reason != reason || e.Code != code || !strings.Contains(e.Detail, detail) {
			t.Errorf("%s: got %+v, want %v %d %q", child, e, reason, code, detail)
		}
	}
	check("n0/exits#1", sys.Exited, 3, "")
	check("n0/sleeps#1", sys.Killed, -1, "by n0@1")
	check("n0/panics#1", sys.Faulted, -1, "boom")
	check("n0/nowhere#1", sys.StartFailed, -1, "no such image: nowhere")
	if n := len(kinds(s, RecTimerSet)); n != 1 {
		t.Errorf("%d timers set, want only n0's: the faulting turn's effects are thrown away", n)
	}
}

// With FailRun, a panic stops the run with ErrProgramFault, naming the
// identity, the time, the event and the panic.
func TestFailRunStopsTheRun(t *testing.T) {
	s := treeSim(testConfig(1), Programs{"n0": func([]byte) sys.Program {
		return script{start: func(c sys.Ctx) { c.SetTimer("t", 7) }, timer: func(sys.Ctx, string) { panic("kaput") }}
	}}, "n0")
	err := s.RunUntil(100)
	if !errors.Is(err, ErrProgramFault) {
		t.Fatalf("got %v, want ErrProgramFault", err)
	}
	for _, want := range []string{"n0@1", "t=7", "kaput", "#"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not say %q", err, want)
		}
	}
}

// A dead process's timers never fire and messages to it are dropped, but
// what it sent still arrives.
func TestDeadProcessTimersAndMessages(t *testing.T) {
	var got []string
	cfg := delayedConfig(1, 10)
	s := treeSim(cfg, Programs{
		"a": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Send("b", []byte("from a"))
				c.SetTimer("late", 50)
				c.Exit(0) // the root exits: a goes down, writes kept
			}, timer: func(sys.Ctx, string) { got = append(got, "a's timer fired") }}
		},
		"b": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) { c.SetTimer("t", 2) },
				timer: func(c sys.Ctx, _ string) { c.Send("a", []byte("to dead a")) },
				msg:   func(c sys.Ctx, _ sys.Addr, d []byte) { got = append(got, string(d)) },
			}
		},
	}, "a", "b")
	run(t, s, 100)
	if !slices.Equal(got, []string{"from a"}) {
		t.Fatalf("got %q, want only a's message", got)
	}
	if droppedFor(s, "process gone") != 1 { // the timer
		t.Errorf("%d process-gone drops, want 1 for a's timer", droppedFor(s, "process gone"))
	}
	if droppedFor(s, "no such address") != 1 { // b's message, resolved at send
		t.Errorf("%d no-such-address drops, want 1", droppedFor(s, "no such address"))
	}
}

// A restart keeps the address, raises the incarnation, starts the counters
// again and draws a different random sequence.
func TestRestartKeepsAddressNewIncarnation(t *testing.T) {
	type life struct {
		child sys.Addr
		draw  int64
	}
	var lives []life
	s := treeSim(testConfig(1), Programs{
		"n0": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				lives = append(lives, life{c.Spawn(sys.SpawnSpec{Image: "kid"}), c.Rand().Int64N(1 << 60)})
			}}
		},
		"kid": func([]byte) sys.Program { return script{} },
	}, "n0")
	s.Submit(10, Crash{Machine: "n0", Downtime: 5})
	run(t, s, 100)

	if len(lives) != 2 {
		t.Fatalf("%d lives, want 2", len(lives))
	}
	if lives[0].child != "n0/kid#1" || lives[1].child != "n0/kid#1" {
		t.Fatalf("children %v and %v, want n0/kid#1 both times", lives[0].child, lives[1].child)
	}
	if lives[0].draw == lives[1].draw {
		t.Fatal("the restarted machine drew the same number")
	}
	sp := kinds(s, RecSpawned)
	if sp[len(sp)-1].Proc != "n0@2/kid#1" {
		t.Fatalf("second life's child is %s, want n0@2/kid#1", sp[len(sp)-1].Proc)
	}
}

// Kill of a descendant that already died is refused; of a non-descendant it
// is a fault.
func TestKillRules(t *testing.T) {
	s := treeSim(testConfig(1), Programs{
		"n0": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) {
					c.Kill("n0/ghost#1")
					c.SetTimer("x", 2)
				},
				timer: func(c sys.Ctx, _ string) { c.Kill("n1") },
			}
		},
		"n1": func([]byte) sys.Program { return script{} },
	}, "n0", "n1")
	run(t, s, 1)
	if got := droppedOrRefused(s, "no such process"); got != 1 {
		t.Fatalf("%d refused kills, want 1", got)
	}
	if err := s.RunUntil(5); !errors.Is(err, ErrProgramFault) {
		t.Fatalf("killing a non-descendant gave %v, want ErrProgramFault", err)
	}
}

// A timed restart after a manual Restart is dropped.
func TestTimedRestartAfterManualIsDropped(t *testing.T) {
	s := treeSim(testConfig(1), Programs{"n0": func([]byte) sys.Program { return script{} }}, "n0")
	s.Submit(10, Crash{Machine: "n0", Downtime: 50})
	s.Submit(20, Restart{Machine: "n0"})
	run(t, s, 100)
	if got := droppedFor(s, "restart superseded"); got != 1 {
		t.Fatalf("%d superseded restarts, want 1", got)
	}
	if s.machines["n0"].incarnation != 2 {
		t.Fatalf("incarnation %d, want 2", s.machines["n0"].incarnation)
	}
}

// A spawn and then a send to the child in the same turn: the message comes
// after the child's OnStart. A message sent before the child existed is
// dropped.
func TestSpawnThenSend(t *testing.T) {
	var got []string
	s := treeSim(testConfig(1), Programs{
		"n0": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Send("n0/kid#1", []byte("too early"))
				kid := c.Spawn(sys.SpawnSpec{Image: "kid"})
				c.Send(kid, []byte("hello"))
			}}
		},
		"kid": func([]byte) sys.Program {
			return script{
				start: func(sys.Ctx) { got = append(got, "start") },
				msg:   func(_ sys.Ctx, _ sys.Addr, d []byte) { got = append(got, string(d)) },
			}
		},
	}, "n0")
	run(t, s, 10)
	if !slices.Equal(got, []string{"start", "hello"}) {
		t.Fatalf("kid saw %q, want start then hello", got)
	}
	if droppedFor(s, "no such address") != 1 {
		t.Fatal("the early message was not dropped as no such address")
	}
}

// The Kill input on a root takes the machine down with writes kept.
func TestKillInputOnRoot(t *testing.T) {
	s := treeSim(testConfig(1), Programs{"n0": func([]byte) sys.Program {
		return script{start: func(c sys.Ctx) { c.Volume("data").Put("k", []byte("v")) }}
	}}, "n0")
	s.Submit(5, Kill{Addr: "n0"})
	run(t, s, 10)
	if s.Status("n0") != Crashed {
		t.Fatalf("n0 is %v, want down", s.Status("n0"))
	}
	if v, ok := s.Get("n0", "k"); !ok || string(v) != "v" {
		t.Fatal("the unsynced write was lost")
	}
}

// isolation: machine c with a busy process tree that talks only to itself
// changes nothing about a and b: not their names, not their draws, not their
// records. Seq numbers are global, so the comparison leaves out Event,
// Parent and N.
func TestIsolation(t *testing.T) {
	progs := Programs{
		"a": func([]byte) sys.Program { return chatty{peer: "b"} },
		"b": func([]byte) sys.Program { return chatty{peer: "a"} },
		"c": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) { c.Spawn(sys.SpawnSpec{Image: "busy"}) }}
		},
		"busy": func([]byte) sys.Program { return chatty{peer: "c/busy#1"} },
	}
	about := func(s *Sim) []string {
		var out []string
		for _, r := range recs(s).all {
			if strings.HasPrefix(r.Proc, "a@") || strings.HasPrefix(r.Proc, "b@") ||
				strings.HasPrefix(r.Peer, "a@") || strings.HasPrefix(r.Peer, "b@") {
				r.N, r.Event, r.Parent = 0, 0, 0
				out = append(out, r.String())
			}
		}
		return out
	}
	// step 6: it holds with loss and duplication on too
	for _, net := range []LinkConfig{
		{Delay: DelaySpec{Kind: DelayUniform, Base: 1, Spread: 9}},
		{Delay: DelaySpec{Kind: DelayUniform, Base: 1, Spread: 9}, LossPPM: 200_000, DupPPM: 200_000},
	} {
		cfg := func() tcfg {
			c := testConfig(9)
			c.net = &net
			return c
		}
		alone := treeSim(cfg(), progs, "a", "b")
		run(t, alone, 500)
		crowded := treeSim(cfg(), progs, "a", "b", "c")
		run(t, crowded, 500)

		x, y := about(alone), about(crowded)
		if len(x) == 0 {
			t.Fatal("no records about a and b")
		}
		if !slices.Equal(x, y) {
			for i := range min(len(x), len(y)) {
				if x[i] != y[i] {
					t.Fatalf("%+v: record %d about a or b differs:\n%s\n%s", net, i, x[i], y[i])
				}
			}
			t.Fatalf("%+v: %d records about a and b alone, %d with c", net, len(x), len(y))
		}
	}
}
