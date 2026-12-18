package sim

import (
	"slices"
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

type timerOrder struct {
	names []string
	arm   []string
}

func (n *timerOrder) OnStart(ctx sys.Ctx) {
	for _, name := range n.arm {
		ctx.SetTimer(name, 10) // all three land on the same instant
	}
}

func (n *timerOrder) OnTimer(_ sys.Ctx, name string) {
	n.names = append(n.names, name)
}

func (n *timerOrder) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// Two events at the same instant must pop in Seq order, always. If this ever
// depends on heap internals, every run becomes irreproducible.
func TestSameInstantResolvesBySeq(t *testing.T) {
	made := map[sys.Addr]*timerOrder{}
	s := newSim(testConfig(1), ids(0),
		stable(made, func(sys.Addr) *timerOrder {
			return &timerOrder{arm: []string{"a", "b", "c"}}
		}))
	start(s)

	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}

	got := made[n(0)].names
	want := []string{"a", "b", "c"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// push panics rather than silently scheduling in the past.
func TestScheduleInThePastPanics(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	start(s)
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}

	defer func() {
		if recover() == nil {
			t.Fatal("scheduling before now did not panic")
		}
	}()
	s.push(Event{At: 50, Kind: EvTimer, Target: n(0)})
}

type parentProbe struct {
	peer sys.Addr
}

func (n *parentProbe) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("t", 10)
}

func (n *parentProbe) OnTimer(ctx sys.Ctx, _ string) {
	ctx.Send(n.peer, msg(1))
}

func (n *parentProbe) OnMessage(sys.Ctx, sys.Addr, []byte) {}

// Event.Parent links an event to the one whose handler caused it, so a trace
// can be read as a causal tree.
func TestParentLinksToCausingEvent(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), func(id sys.Addr) sys.Program {
		return &parentProbe{peer: other(id)}
	})
	start(s)
	if err := s.RunUntil(100); err != nil {
		t.Fatal(err)
	}

	bySeq := map[uint64]Record{}
	var deliveries []Record
	for _, e := range recs(s).all {
		if e.Kind != RecHandled {
			continue
		}
		bySeq[e.Event] = e
		if isDelivery(e) {
			deliveries = append(deliveries, e)
		}
	}

	if len(deliveries) == 0 {
		t.Fatal("no delivery in the trace")
	}

	for _, d := range deliveries {
		parent, ok := bySeq[d.Parent]
		if !ok {
			t.Fatalf("delivery seq=%d has Parent=%d, which is not in the trace",
				d.Event, d.Parent)
		}
		if !strings.HasPrefix(parent.Name, "timer:") {
			t.Fatalf("delivery seq=%d points at a %s, want the timer that sent it",
				d.Event, parent.Name)
		}
		// The timer ran on the node that sent the message.
		if parent.Proc != d.Peer {
			t.Fatalf("delivery seq=%d from %s points at a timer on %s",
				d.Event, d.Peer, parent.Proc)
		}
	}
}

func (*timerOrder) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*parentProbe) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}
