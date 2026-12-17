package sim

import (
	"errors"
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

func TestRunUntilAdvancesClockWithEmptyQueue(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	start(s)

	if err := s.RunUntil(500); err != nil {
		t.Fatal(err)
	}
	if got := s.Now(); got != 500 {
		t.Fatalf("Now() = %d, want 500", got)
	}
}

func TestStepStopsEarlyWhenQueueDrains(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	start(s)

	before := s.Now()
	if err := s.Step(100); err != nil { // nothing to do
		t.Fatalf("Step on an empty queue returned %v, want nil", err)
	}
	if s.Now() != before {
		t.Fatalf("Now() moved from %d to %d on an empty queue", before, s.Now())
	}
}

type runaway struct{}

func (runaway) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("spin", 0)
}
func (runaway) OnTimer(ctx sys.Ctx, name string) {
	ctx.SetTimer(name, 0)
}
func (runaway) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// A zero-delay timer re-armed from its own handler is a realistic protocol bug.
// Without the cap it hangs the test binary instead of failing it.
func TestMaxEventsStopsRunawayLoop(t *testing.T) {
	cfg := testConfig(1)
	cfg.MaxEvents = 1000
	s := newSim(cfg, ids(0), func(sys.Addr) sys.Program { return runaway{} })
	start(s)

	err := s.RunUntil(1_000_000)
	if !errors.Is(err, ErrMaxEvents) {
		t.Fatalf("err = %v, want ErrMaxEvents", err)
	}
	if len(recs(s).all) == 0 {
		t.Fatal("trace is empty; it should survive the cap for diagnosis")
	}
}

// There is nothing to run programs with.
func TestNewRejectsNilLoader(t *testing.T) {
	defer wantPanic(t, "nil Loader")()
	New(Config{})
}

// A second Boot of a name is refused, the first machine stays.
func TestBootRefusesDuplicateName(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1, 1), noop)
	start(s)
	if got := len(recs(s).filter(func(r Record) bool { return r.Kind == RecRefused && r.Detail == "machine exists" })); got != 1 {
		t.Fatalf("%d refused boots, want 1", got)
	}
	if got := s.Machines(); len(got) != 2 {
		t.Fatalf("machines %v, want n0 n1", got)
	}
}

// A machine name is a name segment. An empty one would look like "no
// machine" in the records. A bad name is refused, not a panic.
func TestBootRefusesBadNames(t *testing.T) {
	for _, bad := range []sys.Addr{"", "N0", "a/b", "@outside", sys.Addr(strings.Repeat("a", 65))} {
		s := newSim(testConfig(1), []sys.Addr{bad}, noop)
		start(s)
		if len(s.Machines()) != 0 || len(recs(s).filter(func(r Record) bool { return r.Kind == RecRefused && r.Name == "boot" })) != 1 {
			t.Errorf("boot of %q was not refused", bad)
		}
	}
}

// An image the Loader doesn't know leaves the machine there but down,
// and a later Restart tries again.
func TestBootOfUnknownImageLeavesMachineDown(t *testing.T) {
	s := newSim(testConfig(1), ids(0), nil)
	start(s)
	if got := s.Status(n(0)); got != Crashed {
		t.Fatalf("status %v, want down", got)
	}
	if got := droppedOrRefused(s, "no such image: n0"); got != 1 {
		t.Fatalf("%d refused starts, want 1", got)
	}
}

// Skew comes from the Boot input: each machine its own fixed offset.
func TestClockSkew(t *testing.T) {
	cfg := testConfig(5)
	cfg.Loader = factoryLoader{def: noop}
	s := New(cfg.Config)
	for i, skew := range []Duration{-700, 0, 300} {
		s.Submit(0, Boot{Name: n(i), Image: "x", Skew: skew})
	}
	start(s)
	if err := s.RunUntil(1000); err != nil {
		t.Fatal(err)
	}
	for i, want := range []Duration{-700, 0, 300} {
		if got := Duration(s.machines[n(i)].clock.now(s.Now()) - s.Now()); got != want {
			t.Fatalf("n%d offset %d, want %d", i, got, want)
		}
	}
}

// The sender keeps its buffer and changes it while the message is on the
// wire. Send copied it, so what arrives is what was sent.
func TestSendCopiesBuffer(t *testing.T) {
	buf := []byte("before")
	var got []byte
	s := newSim(delayedConfig(1, 10), ids(0, 1), func(id sys.Addr) sys.Program {
		if id != n(0) {
			return effectHandler{onMessage: func(_ sys.Ctx, _ sys.Addr, b []byte) { got = b }}
		}
		return effectHandler{
			onRestart: func(c sys.Ctx) {
				c.Send(n(1), buf)
				copy(buf, "after!") // same turn, after Send
				c.SetTimer("change", 5)
			},
			onTimer: func(sys.Ctx, string) { copy(buf, "later!") },
		}
	})
	start(s)

	if err := s.RunUntilQuiescent(); err != nil {
		t.Fatal(err)
	}
	if string(got) != "before" {
		t.Fatalf("got %q, want %q", got, "before")
	}
}

type panicky struct {
	onBoot  bool // panic in the first OnRestart
	negTime bool // set a negative timer from OnRestart
}

func (n *panicky) OnStart(ctx sys.Ctx) {
	if n.onBoot {
		panic("boom at boot")
	}
	if n.negTime {
		ctx.SetTimer("t", -1)
	}
}

func (n *panicky) OnTimer(sys.Ctx, string)             {}
func (n *panicky) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// these panics must come back as run errors. Sweep runs sims in goroutines,
// so a panic that escapes kills the whole sweep.
func TestPanicsBecomeRunErrors(t *testing.T) {
	cases := []struct {
		name  string
		start func() *Sim
		want  error
	}{
		{"panic in first OnRestart", func() *Sim {
			s := newSim(testConfig(1), ids(0),
				func(sys.Addr) sys.Program { return &panicky{onBoot: true} })
			start(s)
			return s
		}, ErrProgramFault},
		{"negative timer", func() *Sim {
			s := newSim(testConfig(1), ids(0),
				func(sys.Addr) sys.Program { return &panicky{negTime: true} })
			start(s)
			return s
		}, ErrProgramFault},
		{"factory panics on restart", func() *Sim {
			boots := 0
			s := newSim(testConfig(1), ids(0), func(sys.Addr) sys.Program {
				if boots++; boots > 1 {
					panic("factory boom")
				}
				return noopProgram{}
			})
			start(s)
			s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 10})
			return s
		}, ErrProgramFault},
		{"input apply panics", func() *Sim {
			s := newSim(testConfig(1), ids(0), noop)
			start(s)
			s.Submit(s.Now(), panicInput{})
			return s
		}, ErrHarnessPanic},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var s *Sim
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("panic escaped: %v", r)
					}
				}()
				s = c.start()
			}()
			err := s.RunUntil(100)
			if !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
}

// after a panic in Start, every run method returns the error
func TestBootErrorIsSticky(t *testing.T) {
	s := newSim(testConfig(1), ids(0),
		func(sys.Addr) sys.Program { return &panicky{onBoot: true} })
	start(s)
	for name, run := range map[string]func() error{
		"RunUntil":          func() error { return s.RunUntil(100) },
		"Step":              func() error { return s.Step(1) },
		"RunUntilQuiescent": s.RunUntilQuiescent,
	} {
		if err := run(); !errors.Is(err, ErrProgramFault) {
			t.Errorf("%s: got %v, want ErrProgramFault", name, err)
		}
	}
}

// time never goes back
func TestRunUntilEarlierTimeKeepsNow(t *testing.T) {
	s := newSim(testConfig(1), ids(0), noop)
	start(s)
	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(10); err != nil {
		t.Fatal(err)
	}
	if s.Now() != 50 {
		t.Fatalf("now = %d after RunUntil(10), want 50", s.Now())
	}
}

type bootWriter struct{ noopProgram }

func (bootWriter) OnStart(ctx sys.Ctx) {
	ctx.Volume("data").Put("booted", []byte{1})
	ctx.Volume("data").Sync()
}

// a bad state made by OnStart is caught in that step, not blamed on a later
// event
func TestInvariantsRunAfterStart(t *testing.T) {
	s := newSim(testConfig(1), ids(0), func(sys.Addr) sys.Program { return bootWriter{} })
	s.AddInvariant(func(s *Sim) error {
		if v := s.Volume("n0"); v == nil {
			return nil // not booted yet
		}
		if _, ok := s.Volume("n0").Get("booted"); ok {
			return errors.New("booted")
		}
		return nil
	})
	start(s)
	err := s.RunUntil(100)
	var ie *InvariantError
	if !errors.As(err, &ie) {
		t.Fatalf("got %v, want InvariantError", err)
	}
	starts := recs(s).filter(func(r Record) bool { return r.Kind == RecHandled && r.Name == "start" })
	if ie.At != 0 || len(starts) != 1 || ie.Seq != starts[0].Event {
		t.Fatalf("invariant blamed on t=%d #%d, want the start event", ie.At, ie.Seq)
	}
}

// callers can't reorder the sim's node list
func TestNodesReturnsCopy(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1, 2), noop)
	start(s)
	s.Machines()[0] = "n9"
	if s.Machines()[0] != n(0) {
		t.Fatal("Nodes returned the internal slice")
	}
}

func (runaway) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*panicky) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (bootWriter) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

// panicInput is an input whose apply panics: a harness bug.
type panicInput struct{}

func (panicInput) String() string { return "panic" }
func (panicInput) apply(*Sim)     { panic("boom in apply") }

func droppedOrRefused(s *Sim, detail string) int {
	return len(recs(s).filter(func(r Record) bool {
		return (r.Kind == RecRefused || r.Kind == RecDropped) && r.Detail == detail
	}))
}

// A panic in an observer stops the run with ErrHarnessPanic, even under
// KillProcess, and is not blamed on the program.
func TestObserverPanicIsAHarnessPanic(t *testing.T) {
	cfg := testConfig(1)
	cfg.OnFault = KillProcess
	cfg.Observers = append(cfg.Observers, ObserverFunc(func(r Record) {
		if r.Kind == RecTimerSet {
			panic("observer broke")
		}
	}))
	s := newSim(cfg, ids(0), func(sys.Addr) sys.Program { return namedTimer{name: "t"} })
	err := s.RunUntil(100)
	if !errors.Is(err, ErrHarnessPanic) || !strings.Contains(err.Error(), "observer broke") {
		t.Fatalf("got %v, want ErrHarnessPanic from the observer", err)
	}
	if s.Status(n(0)) != Healthy {
		t.Fatal("the program was blamed for the observer's panic")
	}
}
