package sim

import (
	"errors"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

type timerCount struct {
	fires int
}

func (n *timerCount) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("t", 10)
	ctx.SetTimer("t", 20) // same name: replaces, does not stack
}

func (n *timerCount) OnTimer(sys.Ctx, string) {
	n.fires++
}

func (n *timerCount) OnMessage(sys.Ctx, sys.Addr, []byte) {}

func TestSetTimerResetsRatherThanStacks(t *testing.T) {
	made := map[sys.Addr]*timerCount{}
	s := newSim(testConfig(1), ids(0),
		stable(made, func(sys.Addr) *timerCount {
			return &timerCount{}
		}))
	start(s)
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}

	if made[n(0)].fires != 1 {
		t.Fatalf("timer fired %d times, want 1 (SetTimer stacked instead of "+
			"resetting)", made[n(0)].fires)
	}
}

type cancelProbe struct {
	secondFired int
}

func (n *cancelProbe) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("kill", 10)
	ctx.SetTimer("second", 50)
}

func (n *cancelProbe) OnTimer(ctx sys.Ctx, name string) {
	switch name {
	case "kill":
		ctx.CancelTimer("second")
	case "second":
		n.secondFired++
	}
}

func (n *cancelProbe) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// CancelTimer bumps the token so a pending fire goes stale.
func TestCancelTimerPreventsFire(t *testing.T) {
	made := map[sys.Addr]*cancelProbe{}
	s := newSim(testConfig(1), ids(0),
		stable(made, func(sys.Addr) *cancelProbe { return &cancelProbe{} }))
	start(s)
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}

	if made[n(0)].secondFired != 0 {
		t.Fatalf("cancelled timer fired %d times", made[n(0)].secondFired)
	}
}

type armOnceThenCount struct {
	armed bool
	fires int
}

func (n *armOnceThenCount) OnStart(ctx sys.Ctx) {
	// only the first boot arms; a survivor would fire later
	if !n.armed {
		ctx.SetTimer("t", 100)
		n.armed = true
	}
}

func (n *armOnceThenCount) OnTimer(sys.Ctx, string) {
	n.fires++
}

func (n *armOnceThenCount) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// // Timers set before a crash do not fire after the restart.
func TestTimersDoNotSurviveCrash(t *testing.T) {
	made := map[sys.Addr]*armOnceThenCount{}
	s := newSim(testConfig(1), ids(0, 1),
		stable(made, func(sys.Addr) *armOnceThenCount {
			return &armOnceThenCount{}
		}))
	start(s)

	s.Submit(50, Crash{Machine: n(0), Downtime: 10}) // back up at t=60
	if err := s.RunUntil(300); err != nil {
		t.Fatal(err)
	}

	if made[n(0)].fires != 0 {
		t.Fatalf("timer armed before the crash fired %d times after restart",
			made[n(0)].fires)
	}
}

// // A superseded timer is traced, not silently dropped.
func TestSupersededTimerIsTraced(t *testing.T) {
	made := map[sys.Addr]*timerCount{}
	s := newSim(testConfig(1), ids(0),
		stable(made, func(sys.Addr) *timerCount {
			return &timerCount{}
		}))
	start(s)
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}

	got := recs(s).filter(func(r Record) bool {
		return r.Kind == RecDropped && r.Detail == "timer superseded"
	})
	if len(got) == 0 {
		t.Fatal("superseded timer was dropped without a trace entry")
	}
}

type ctxSaver struct {
	saved sys.Ctx
}

func (n *ctxSaver) OnStart(ctx sys.Ctx) {
	n.saved = ctx
	ctx.SetTimer("t", 10)
}

func (n *ctxSaver) OnTimer(sys.Ctx, string) {
	n.saved.Send("n1", msg(1)) // dead Ctx from a previous callback
}

func (n *ctxSaver) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// A saved Ctx would otherwise write effects into whatever buffer is current,
// which means one node's send landing in another node's turn. The generation
// counter catches it.
// The panic comes back as a run error, like any handler panic.
func TestSavedCtxPanics(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1),
		func(sys.Addr) sys.Program { return &ctxSaver{} })
	start(s)
	if err := s.RunUntil(100); !errors.Is(err, ErrProgramFault) {
		t.Fatalf("using a Ctx outside its callback gave %v, want ErrProgramFault", err)
	}
}

type ctxKeeper struct {
	saved sys.Ctx
	steal *sys.Ctx // use another node's Ctx in OnRestart
}

func (n *ctxKeeper) OnStart(ctx sys.Ctx) {
	if n.steal != nil {
		(*n.steal).Volume("data").Put("stolen", []byte{1})
		return
	}
	n.saved = ctx
	ctx.SetTimer("t", 10)
}

func (n *ctxKeeper) OnTimer(ctx sys.Ctx, _ string) { n.saved = ctx }

func (n *ctxKeeper) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// a saved Ctx must panic after its callback, even if no other event ran
func TestCtxPanicsAfterCallbackReturns(t *testing.T) {
	made := map[sys.Addr]*ctxKeeper{}
	s := newSim(testConfig(1), ids(0),
		stable(made, func(sys.Addr) *ctxKeeper { return &ctxKeeper{} }))
	start(s)
	if err := s.RunUntil(10); err != nil {
		t.Fatal(err)
	}

	defer wantPanic(t, "Send on a Ctx kept after OnTimer returned")()
	made[n(0)].saved.SetTimer("x", 1)
}

// in Start no event has run yet, so every OnRestart Ctx has the same gen.
// node 1 using node 0's Ctx must still panic.
func TestCtxFromOtherNodeStartPanics(t *testing.T) {
	made := map[sys.Addr]*ctxKeeper{}
	s := newSim(testConfig(1), ids(0, 1),
		stable(made, func(id sys.Addr) *ctxKeeper {
			k := &ctxKeeper{}
			if id == n(1) {
				k.steal = &made[n(0)].saved
			}
			return k
		}))

	start(s)
	if err := s.RunUntil(1); !errors.Is(err, ErrProgramFault) {
		t.Fatalf("got %v, want ErrProgramFault", err)
	}
	if _, ok := s.Volume("n1").Get("stolen"); ok {
		t.Fatal("n0 Ctx wrote to n1 disk")
	}
}

type crasher struct {
	noopProgram
	after bool // ran past the Crash call
}

func (n *crasher) OnMessage(ctx sys.Ctx, from sys.Addr, _ []byte) {
	ctx.Volume("data").Put("a", []byte{1})
	ctx.Volume("data").Sync()
	ctx.Volume("data").Put("b", []byte{1}) // not synced: the crash loses it
	ctx.Send(from, msg(7))
	ctx.CrashMachine(50)
	n.after = true
	ctx.Volume("data").Put("c", []byte{1})
}

type counter struct {
	noopProgram
	got int
}

func (n *counter) OnMessage(sys.Ctx, sys.Addr, []byte) { n.got++ }

// what the callback did before Crash still happens, then the node crashes:
// synced writes stay, unsynced ones are lost, sends are on the wire, and the
// rest of the callback never runs
func TestCrashInsideCallback(t *testing.T) {
	c := &crasher{}
	peer := &counter{}
	s := newSim(delayedConfig(1, 5), ids(0, 1), func(id sys.Addr) sys.Program {
		if id == n(0) {
			return c
		}
		return peer
	})
	start(s)
	s.send(n(1), "n1@1", n(0), msg(1))
	if err := s.RunUntil(20); err != nil {
		t.Fatal(err)
	}

	if c.after {
		t.Fatal("the callback kept running after Crash")
	}
	if got := s.Status(n(0)); got != Crashed {
		t.Fatalf("n0 is %v, want Crashed", got)
	}
	if _, ok := s.Volume("n0").Get("a"); !ok {
		t.Fatal("synced write before the crash was lost")
	}
	for _, k := range []string{"b", "c"} {
		if _, ok := s.Volume("n0").Get(k); ok {
			t.Fatalf("%q survived the crash", k)
		}
	}
	if peer.got != 1 {
		t.Fatalf("peer got %d messages, want the one sent before the crash", peer.got)
	}
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Healthy {
		t.Fatalf("n0 is %v after its downtime, want Healthy", got)
	}
}

func (*timerCount) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*cancelProbe) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*armOnceThenCount) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*ctxSaver) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*ctxKeeper) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}
