package sim

import (
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

type cancelThenSet struct {
	fires int
}

func (n *cancelThenSet) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("t", 10)
}

func (n *cancelThenSet) OnTimer(ctx sys.Ctx, name string) {
	n.fires++
	ctx.CancelTimer(name)
	ctx.SetTimer(name, 10) // the set comes after, so it wins
}

func (n *cancelThenSet) OnMessage(sys.Ctx, sys.Addr, []byte) {}

func TestCancelThenSetLeavesTimerArmed(t *testing.T) {
	made := map[sys.Addr]*cancelThenSet{}
	s := newSim(testConfig(1), ids(0),
		stable(made, func(sys.Addr) *cancelThenSet { return &cancelThenSet{} }))
	start(s)
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}

	if made[n(0)].fires < 5 {
		t.Fatalf("timer fired %d times in 100ms at 10ms intervals; the re-arm "+
			"was cancelled", made[n(0)].fires)
	}
}

func TestCancelAfterSetInTheSameTurn(t *testing.T) {
	fired := 0

	s := newSim(testConfig(1), ids(0),
		func(id sys.Addr) sys.Program {
			return effectHandler{
				onRestart: func(c sys.Ctx) {
					c.SetTimer("t", 10)
					c.CancelTimer("t")
				},
				onTimer: func(c sys.Ctx, name string) { fired++ },
			}
		})
	start(s)

	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}

	if fired != 0 {
		t.Fatalf("the handler cancelled the timer after setting it, but it fired %d time(s)", fired)
	}
}

type orderedEffects struct {
	peer      sys.Addr
	sendFirst bool
}

func (n *orderedEffects) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("go", 10)
}

func (n *orderedEffects) OnTimer(ctx sys.Ctx, _ string) {
	if n.sendFirst {
		ctx.Send(n.peer, msg(1))
	}
	ctx.Volume("data").Put("vote", []byte("3"))
	ctx.Volume("data").Sync()
	if !n.sendFirst {
		ctx.Send(n.peer, msg(1))
	}
}

func (n *orderedEffects) OnMessage(sys.Ctx, sys.Addr, []byte) {}

func TestEffectsApplyInEmissionOrder(t *testing.T) {
	cases := []struct {
		name      string
		sendFirst bool
	}{
		{"send then write", true},
		{"write then send", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSim(testConfig(1), ids(0, 1),
				func(id sys.Addr) sys.Program {
					if id == n(0) {
						return &orderedEffects{peer: n(1), sendFirst: tc.sendFirst}
					}
					return noopProgram{}
				})
			start(s)
			if err := s.RunUntil(100); err != nil {
				t.Fatal(err)
			}

			wroteAt, sentAt := -1, -1
			for i, e := range recs(s).all {
				switch {
				case e.Kind == RecWrite && wroteAt < 0:
					wroteAt = i
				case e.Kind == RecSent && sentAt < 0:
					sentAt = i
				}
			}
			if wroteAt < 0 || sentAt < 0 {
				t.Fatalf("missing entries: write=%d send=%d", wroteAt, sentAt)
			}

			if tc.sendFirst && sentAt > wroteAt {
				t.Fatal("the callback sent first; the send was applied after the write")
			}
			if !tc.sendFirst && wroteAt > sentAt {
				t.Fatal("the callback wrote first; the write was applied after the send")
			}
		})
	}
}

type bufferReuser struct {
	buf []byte
}

func (n *bufferReuser) OnStart(ctx sys.Ctx) {
	n.buf = []byte("first")
	ctx.Volume("data").Put("k", n.buf)
	ctx.Volume("data").Sync()
	copy(n.buf, "XXXXX") // caller mutates its buffer after handing it over
}

func (n *bufferReuser) OnMessage(sys.Ctx, sys.Addr, []byte) {}
func (n *bufferReuser) OnTimer(sys.Ctx, string)             {}

// Put clones. A handler reusing a buffer would otherwise corrupt an earlier
// write, and that corruption would be schedule-dependent.
func TestPutClonesValue(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1),
		func(sys.Addr) sys.Program { return &bufferReuser{} })
	start(s)

	v, ok := s.Volume("n0").Get("k")
	if !ok {
		t.Fatal("nothing stored")
	}
	if string(v) != "first" {
		t.Fatalf("stored value = %q, want \"first\"; Put aliased the caller's "+
			"buffer", v)
	}
}

func (*cancelThenSet) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*orderedEffects) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*bufferReuser) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}
