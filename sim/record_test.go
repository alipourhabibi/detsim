package sim

import (
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

type senderAt struct {
	peer sys.Addr
	at   Duration
}

func (n *senderAt) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("go", n.at)
}

func (n *senderAt) OnTimer(ctx sys.Ctx, _ string) {
	ctx.Send(n.peer, msg(1))
}

func (n *senderAt) OnMessage(sys.Ctx, sys.Addr, []byte) {}

func TestStaleEpochEventIsDropped(t *testing.T) {
	s := newSim(delayedConfig(1, 100), ids(0, 1),
		func(id sys.Addr) sys.Program {
			if id == n(0) {
				return &senderAt{peer: n(1), at: 10}
			}
			return noopProgram{}
		})
	start(s)

	// Sent at t=10, arrives t=110. Crash and restart node 1 in between.
	s.Submit(20, Crash{Machine: n(1), Downtime: 10})
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}

	// The address came back, but the message was for the old process
	if droppedFor(s, "process gone") == 0 {
		t.Fatal("no process-gone drop; the restart did not invalidate the " +
			"in-flight message")
	}
}

func TestEventToCrashedNodeIsDropped(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1),
		func(id sys.Addr) sys.Program {
			if id == n(0) {
				return &senderAt{peer: n(1), at: 50}
			}
			return noopProgram{}
		})
	start(s)

	s.Submit(10, Crash{Machine: n(1), Downtime: 0}) // stays down
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}

	// A down machine has no live process to resolve the address to
	if droppedFor(s, "no such address") == 0 {
		t.Fatal("message to a crashed node was not dropped with 'no such address'")
	}
}

// Partition forms AFTER the send. The message left, then died on the wire.
func TestPartitionedInFlightIsDropped(t *testing.T) {
	s := newSim(delayedConfig(1, 100), ids(0, 1),
		func(id sys.Addr) sys.Program {
			if id == n(0) {
				return &senderAt{peer: n(1), at: 10}
			}
			return noopProgram{}
		})
	start(s)

	s.Submit(50, Partition{A: ids(0), B: ids(1)}) // sent 10, lands 110
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}

	if droppedFor(s, "partitioned in flight") == 0 {
		t.Fatal("no in-flight drop; reachability is not rechecked on arrival")
	}
	if n := droppedFor(s, "unreachable at send"); n != 0 {
		t.Fatalf("%d sends reported unreachable, but the partition formed after "+
			"the send", n)
	}
}

// Partition forms BEFORE the send. The message never left.
func TestUnreachableAtSendIsDropped(t *testing.T) {
	s := newSim(delayedConfig(1, 100), ids(0, 1),
		func(id sys.Addr) sys.Program {
			if id == n(0) {
				return &senderAt{peer: n(1), at: 50}
			}
			return noopProgram{}
		})
	start(s)

	s.Submit(10, Partition{A: ids(0), B: ids(1)})
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}

	if droppedFor(s, "unreachable at send") == 0 {
		t.Fatal("send into a partition was not dropped at the source")
	}
	if n := droppedFor(s, "partitioned in flight"); n != 0 {
		t.Fatalf("%d in-flight drops, but nothing should have been scheduled", n)
	}
}

type namedTimer struct {
	noopProgram
	name string
}

func (n namedTimer) OnStart(ctx sys.Ctx) { ctx.SetTimer(n.name, 10) }

// runs that fire different timers must hash differently
func TestHashIncludesTimerName(t *testing.T) {
	hash := func(name string) uint64 {
		s := newSim(testConfig(1), ids(0), func(sys.Addr) sys.Program { return namedTimer{name: name} })
		start(s)
		if err := s.RunUntil(100); err != nil {
			t.Fatal(err)
		}
		return s.Hash()
	}
	if hash("a") == hash("b") {
		t.Fatal("timer \"a\" and timer \"b\" give the same hash")
	}
}

// a restart of a healthy node is dropped, not recorded and then dropped
func TestRestartOfHealthyNodeTracedOnce(t *testing.T) {
	s := newSim(testConfig(1), ids(0), noop)
	start(s)
	s.Submit(s.Now(), Restart{Machine: n(0)})
	if err := s.RunUntil(10); err != nil {
		t.Fatal(err)
	}
	ran := recs(s).filter(func(r Record) bool { return r.Kind == RecRestarted })
	if len(ran) != 0 {
		t.Fatalf("restart recorded as run %d times, want 0", len(ran))
	}
}

// an event that waited on a paused node keeps the parent that caused it
func TestDeferredEventKeepsParent(t *testing.T) {
	made := map[sys.Addr]*pingOnTimer{}
	s := newSim(testConfig(1), ids(0, 1),
		stable(made, func(id sys.Addr) *pingOnTimer { return &pingOnTimer{peer: other(id)} }))
	start(s)
	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}
	s.Submit(s.Now(), Pause{Machine: n(0), Duration: 100})
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}

	bySeq := map[uint64]Record{}
	for _, r := range recs(s).filter(func(r Record) bool { return r.Kind == RecHandled }) {
		bySeq[r.Event] = r
	}
	deferred := recs(s).filter(func(r Record) bool {
		return isDelivery(r) && AddrOf(r.Proc) == n(0) && r.At == 150
	})
	if len(deferred) == 0 {
		t.Fatal("no deferred delivery at resume time")
	}
	for _, r := range deferred {
		if p := bySeq[r.Parent]; p.Name != "timer:t" || AddrOf(p.Proc) != n(1) {
			t.Fatalf("deferred delivery has parent %+v, want n1's timer", p)
		}
	}
}
func (*senderAt) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}
