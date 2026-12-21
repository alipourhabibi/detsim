package sim

import (
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

// one of every input, with every field set
func everyInput() []Input {
	return []Input{
		Boot{Name: "server-1", Image: "docker", Args: []byte{1, 2}, Mounts: map[string]string{"data": "vol-1", "logs": "vol-2"},
			Labels: map[string]string{"dc": "A", "rack": "r1"}, Skew: -500},
		Boot{Name: "n0", Image: "x"},
		Crash{Machine: "server-1", Downtime: 2 * Second},
		Restart{Machine: "server-1"},
		Pause{Machine: "server-1", Duration: 500 * Millisecond},
		Resume{Machine: "server-1"},
		Kill{Addr: "server-1/inner#1"},
		Send{To: "server-1/docker#1", Data: []byte("run")},
		Send{To: "n0"},
		Link{From: "dc=A", To: "dc=B", Config: LinkConfig{Delay: DelaySpec{Kind: DelayUniform, Base: 40_000, Spread: 5000}}},
		Link{From: "*", To: "@outside", Config: LinkConfig{Delay: DelaySpec{Base: 7}, LossPPM: 3, DupPPM: 4, Reorder: true}},
		Degrade{From: "*", To: "server-2", Loss: new(uint32(200_000)), Reorder: new(true)},
		Degrade{From: "n0", To: "n1", Dup: new(uint32(0)), Reorder: new(false)},
		Degrade{From: "n0", To: "n1"},
		Partition{A: []sys.Addr{"server-1", "server-2"}, B: []sys.Addr{"server-3"}},
		Isolate{Machine: "server-3"},
		Block{From: []sys.Addr{"server-1"}, To: []sys.Addr{"server-2", "@outside"}},
		Reset{A: "server-1", B: "@outside"},
		Heal{},
		Heal{Rule: 3},
		Quiesce{},
		VolumeCreate{Name: "vol-1"},
		VolumeWipe{Name: "vol-1"},
		Buggify{Names: []string{"lockserver/skip-sync", "x"}},
		Buggify{},
		CancelScheduled{},
	}
}

// ParseInput(in.String()) gives back an equal input. 10.3.
func TestEveryInputRoundTrips(t *testing.T) {
	for _, in := range everyInput() {
		got, err := ParseInput(in.String())
		if err != nil {
			t.Errorf("%s: %v", in, err)
			continue
		}
		if !reflect.DeepEqual(got, in) {
			t.Errorf("%s read back as %#v", in, got)
		}
	}
}

// An example line of each input kind parses as written.
func TestInputExamplesParse(t *testing.T) {
	for _, line := range []string{
		"boot name=server-1 image=docker args=0x mounts=data:vol-1 labels=dc:A skew=-500",
		"crash machine=server-1 downtime=2000000",
		"restart machine=server-1",
		"pause machine=server-1 duration=500000",
		"resume machine=server-1",
		"kill addr=server-1/inner#1",
		"send to=server-1/docker#1 data=0x72756e",
		"link from=dc=A to=dc=B delay=uniform:40000:5000 loss=0 dup=0 order=fifo",
		"degrade from=* to=server-2 loss=200000 dup=- order=reorder",
		"partition a=server-1,server-2 b=server-3",
		"isolate machine=server-3",
		"block from=server-1 to=server-2,server-3",
		"reset a=server-1 b=server-2",
		"heal rule=0",
		"quiesce",
		"volume-create name=vol-1",
		"volume-wipe name=vol-1",
		"buggify names=lockserver/skip-sync",
		"cancel-scheduled",
	} {
		if _, err := ParseInput(line); err != nil {
			t.Errorf("%v", err)
		}
	}
	for _, bad := range []string{"", "crash", "crash machine=n0", "crash downtime=1 machine=n0",
		"crash machine=n0 downtime=1 extra=2", "send to=n0 data=72", "link from=* to=* delay=slow loss=0 dup=0 order=fifo",
		"degrade from=* to=* loss=- dup=- order=sideways", "explode"} {
		if _, err := ParseInput(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

// chatty keeps a timer going and answers every message, so a run has events
// between any two inputs.
type chatty struct {
	noopProgram
	peer sys.Addr
}

func (c chatty) OnStart(ctx sys.Ctx) { ctx.SetTimer("t", sys.Duration(1+ctx.Rand().Int64N(5))) }

func (c chatty) OnTimer(ctx sys.Ctx, name string) {
	ctx.Send(c.peer, []byte("ping"))
	ctx.SetTimer(name, sys.Duration(1+ctx.Rand().Int64N(5)))
}

func (c chatty) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	if from == sys.Outside || string(data) == "ping" {
		ctx.Send(from, []byte("pong"))
	}
}

func chattySim(seed uint64) *Sim {
	cfg := testConfig(seed)
	cfg.net = &LinkConfig{Delay: DelaySpec{Kind: DelayUniform, Base: 1, Spread: 4}}
	return newSim(cfg, ids(0, 1), func(id sys.Addr) sys.Program { return chatty{peer: other(id)} })
}

// Steps of random sizes with inputs in between, two of them at one time with
// events between them. Replaying the log on a fresh Sim gives the same run.
func TestReplayGivesTheSameRun(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 7))
	a := chattySim(3)
	sameTime := false
	for range 40 {
		if err := a.Step(int(r.Int64N(5))); err != nil {
			t.Fatal(err)
		}
		at := a.Now() + Time(r.Int64N(3))
		switch r.Int64N(4) {
		case 0:
			a.Submit(at, Send{To: n(int(r.Int64N(2))), Data: []byte("hi")})
		case 1:
			a.Submit(at, Pause{Machine: n(1), Duration: 3})
		case 2:
			a.Submit(at, Degrade{From: "*", To: "*", Loss: new(uint32(r.Int64N(300_000)))})
		case 3:
			a.Submit(at, Heal{})
		}
		// a second input at a time that already has events, after some ran
		if !sameTime && a.Step(1) == nil {
			if next, ok := a.queue.Peek(); ok && next.At == a.Now() {
				a.Submit(a.Now(), Send{To: n(0), Data: []byte("same time")})
				sameTime = true
			}
		}
	}
	if !sameTime {
		t.Fatal("setup: never submitted two inputs at one timestamp with events between")
	}
	if err := a.RunUntil(a.Now() + 200); err != nil {
		t.Fatal(err)
	}

	b := chattySim(3)
	// b's setup was submitted by chattySim, like a's: replay what came after
	log := a.Inputs()
	setup := len(b.Inputs())
	b = New(b.cfg)
	if err := b.Replay(log); err != nil {
		t.Fatal(err)
	}
	if got := b.Inputs(); !reflect.DeepEqual(got, log) {
		t.Fatalf("Inputs after Replay differ from the log (%d entries, %d setup)", len(got), setup)
	}
	if err := b.RunUntil(a.Now()); err != nil {
		t.Fatal(err)
	}
	if a.Hash() != b.Hash() || a.EventCount() != b.EventCount() {
		t.Fatalf("replay: hash %x events %d, original %x events %d", b.Hash(), b.EventCount(), a.Hash(), a.EventCount())
	}
}

// Replay needs a fresh Sim, and a log that fits the run.
func TestReplayRefusesAndDiverges(t *testing.T) {
	a := chattySim(1)
	if err := a.Replay(nil); err == nil {
		t.Error("Replay on a Sim with inputs worked")
	}
	b := New(chattySim(1).cfg)
	err := b.Replay([]LoggedInput{{Step: 5, At: 0, In: Heal{}}})
	if !errors.Is(err, ErrReplayDiverged) {
		t.Errorf("Replay past an empty queue: %v, want ErrReplayDiverged", err)
	}
}

// No Submit into the past, and none from inside a step.
func TestSubmitRules(t *testing.T) {
	s := chattySim(1)
	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}
	func() {
		defer wantPanic(t, "Submit into the past")()
		s.Submit(10, Heal{})
	}()
	s.AddInvariant(func(s *Sim) error {
		s.Submit(s.Now(), Heal{})
		return nil
	})
	if err := s.Step(1); !errors.Is(err, ErrHarnessPanic) {
		t.Fatalf("Submit from an invariant gave %v, want ErrHarnessPanic", err)
	}
}

// A failed run is finished. Every run call returns the error, and
// Submit panics.
func TestFailedRunIsFinished(t *testing.T) {
	s := chattySim(1)
	s.Submit(5, panicInput{})
	first := s.RunUntil(100)
	if !errors.Is(first, ErrHarnessPanic) {
		t.Fatalf("got %v, want ErrHarnessPanic", first)
	}
	for _, err := range []error{s.Step(1), s.RunUntil(1000), s.RunUntilQuiescent()} {
		if err != first {
			t.Errorf("later call gave %v, want %v", err, first)
		}
	}
	defer wantPanic(t, "Submit after failure")()
	s.Submit(s.Now(), Heal{})
}

// A Boot in the middle of a run adds a machine that works: it starts, sends
// and is sent to.
func TestBootMidRun(t *testing.T) {
	cfg := testConfig(1)
	cfg.Loader = factoryLoader{def: func(id sys.Addr) sys.Program {
		if id == "n2" {
			return chatty{peer: n(0)}
		}
		return chatty{peer: other(id)}
	}}
	s := New(cfg.Config)
	s.Submit(0, Link{From: "*", To: "*", Config: LinkConfig{Delay: DelaySpec{Base: 2}}})
	s.Submit(0, Boot{Name: n(0), Image: "n0"})
	s.Submit(0, Boot{Name: n(1), Image: "n1"})
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}
	s.Submit(100, Boot{Name: "n2", Image: "n2"})
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(s.Machines(), ids(0, 1, 2)) {
		t.Fatalf("machines %v", s.Machines())
	}
	var sent, answered int
	for _, r := range recs(s).all {
		if r.Kind == RecHandled && r.Name == "message" && r.Peer == "n2@1" {
			sent++
		}
		if r.Kind == RecHandled && r.Name == "message" && r.Proc == "n2@1" {
			answered++
		}
	}
	if sent == 0 || answered == 0 {
		t.Fatalf("n2's messages arrived %d times, answers to it %d times", sent, answered)
	}
}

// The outside sends with the Send input and gets replies over its own link.
func TestSendInputAndReplyToOutside(t *testing.T) {
	s := chattySim(1)
	s.Submit(10, Send{To: n(0), Data: []byte("hello")})
	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}
	got := recs(s).filter(func(r Record) bool { return r.Kind == RecOutsideReceived })
	if len(got) != 1 || string(got[0].Data) != "pong" || got[0].Peer != "n0@1" {
		t.Fatalf("outside got %+v, want one pong from n0@1", got)
	}
}

// Next shows the next event's time without running it, and false once the
// queue is empty.
func TestNext(t *testing.T) {
	s := New(Config{Seed: 1, Loader: Programs{}})
	if _, ok := s.Next(); ok {
		t.Fatal("empty sim has a next event")
	}
	s.Submit(10, Heal{})
	h, ev := s.Hash(), s.EventCount()
	if at, ok := s.Next(); !ok || at != 10 {
		t.Fatalf("Next = %d, %v; want 10, true", at, ok)
	}
	if s.Hash() != h || s.EventCount() != ev || s.Now() != 0 {
		t.Fatal("Next changed the run")
	}
	if err := s.Step(1); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Next(); ok {
		t.Fatal("queue drained but Next still has an event")
	}
}
