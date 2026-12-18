package sim

import (
	"encoding/binary"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

type bootRecorder struct {
	boots     int
	sawOnBoot []byte
	sawOK     bool
}

func (n *bootRecorder) OnStart(ctx sys.Ctx) {
	n.boots++
	v, ok := ctx.Volume("data").Get("k")
	n.sawOnBoot, n.sawOK = append([]byte(nil), v...), ok
	ctx.Volume("data").Put("k", []byte("v1"))
	ctx.Volume("data").Sync()
}

func (n *bootRecorder) OnMessage(sys.Ctx, sys.Addr, []byte) {}
func (n *bootRecorder) OnTimer(sys.Ctx, string)             {}

func TestStoreIsUsableFromFirstBoot(t *testing.T) {
	made := map[sys.Addr]*bootRecorder{}
	s := newSim(testConfig(1), ids(0, 1),
		stable(made, func(sys.Addr) *bootRecorder { return &bootRecorder{} }))
	start(s)

	v, ok := s.Volume("n0").Get("k")
	if !ok || string(v) != "v1" {
		t.Fatalf("first boot did not persist: got %q ok=%v", v, ok)
	}
}

func TestDurableStateSurvivesRestart(t *testing.T) {
	made := map[sys.Addr]*bootRecorder{}
	s := newSim(testConfig(1), ids(0, 1),
		stable(made, func(sys.Addr) *bootRecorder { return &bootRecorder{} }))
	start(s)

	s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 100}) // down, back up at t=100
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}

	if got := s.Status(n(0)); got != Healthy {
		t.Fatalf("node did not come back up: status=%v", got)
	}
	if made[n(0)].boots != 2 {
		t.Fatalf("OnRestart called %d times, want 2 (restart left node inert)",
			made[n(0)].boots)
	}
	if !made[n(0)].sawOK || string(made[n(0)].sawOnBoot) != "v1" {
		t.Fatalf("durable state lost across restart: got %q ok=%v",
			made[n(0)].sawOnBoot, made[n(0)].sawOK)
	}
}

type twoPhaseWriter struct{}

func (twoPhaseWriter) OnStart(ctx sys.Ctx) {
	ctx.Volume("data").Put("synced", []byte("a"))
	ctx.Volume("data").Sync()
	ctx.SetTimer("t", 10)
}

func (twoPhaseWriter) OnTimer(ctx sys.Ctx, _ string) {
	ctx.Volume("data").Put("dirty", []byte("b")) // never synced
}

func (twoPhaseWriter) OnMessage(sys.Ctx, sys.Addr, []byte) {}

func TestCrashLosesUnsyncedWrites(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1),
		func(sys.Addr) sys.Program { return twoPhaseWriter{} })
	start(s)

	if err := s.RunUntil(20); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Volume("n0").Get("dirty"); !ok {
		t.Fatal("setup: unsynced write never landed")
	}

	s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 0}) // stays down
	if err := s.RunUntil(30); err != nil {
		t.Fatal(err)
	}

	if _, ok := s.Volume("n0").Get("synced"); !ok {
		t.Error("synced write did not survive the crash")
	}
	if v, ok := s.Volume("n0").Get("dirty"); ok {
		t.Errorf("unsynced write survived the crash: %q", v)
	}
}

func TestWipeDiskLosesEverything(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1),
		func(sys.Addr) sys.Program { return twoPhaseWriter{} })
	start(s)
	if err := s.RunUntil(20); err != nil {
		t.Fatal(err)
	}

	s.Submit(s.Now(), Crash{Machine: n(0)})
	s.Submit(s.Now(), VolumeWipe{Name: "n0"}) // the disk died too
	if err := s.RunUntil(30); err != nil {
		t.Fatal(err)
	}

	if keys := s.Volume("n0").Keys(); len(keys) != 0 {
		t.Fatalf("disk not wiped, keys remain: %v", keys)
	}
}

func TestPauseResumesAutomatically(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	start(s)

	s.Submit(s.Now(), Pause{Machine: n(0), Duration: 100})
	if err := s.Step(1); err != nil { // apply the pause
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Paused {
		t.Fatalf("status after pause = %v, want Paused", got)
	}

	if err := s.RunUntil(99); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Paused {
		t.Fatalf("status at t=99 = %v, want Paused (resumed early)", got)
	}

	if err := s.RunUntil(101); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Healthy {
		t.Fatalf("status at t=101 = %v, want Healthy (pause never resumed)", got)
	}
}

func TestStaleResumeDoesNotCancelLaterPause(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	start(s)

	s.Submit(s.Now(), Pause{Machine: n(0), Duration: 100}) // token 1, resume scheduled for t=100
	if err := s.Step(1); err != nil {
		t.Fatal(err)
	}

	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}
	s.Submit(s.Now(), Resume{Machine: n(0)}) // unconditional; token 1 now spent
	if err := s.Step(1); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Healthy {
		t.Fatalf("manual resume failed: status=%v", got)
	}

	s.Submit(s.Now(), Pause{Machine: n(0), Duration: 500}) // token 2, resume for t=550
	if err := s.Step(1); err != nil {
		t.Fatal(err)
	}

	// t=100: the token-1 resume fires. It must be rejected as superseded.
	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Paused {
		t.Fatalf("status at t=200 = %v, want Paused (stale resume un-paused a "+
			"later pause)", got)
	}
}

type pingOnTimer struct {
	peer     sys.Addr
	received int
}

func (n *pingOnTimer) AppendDigest(_ sys.View, b []byte) []byte {
	b = append(b, 'P')
	return binary.LittleEndian.AppendUint64(b, uint64(n.received))
}

func (n *pingOnTimer) OnStart(ctx sys.Ctx) {
	ctx.SetTimer("t", 10)
}

func (n *pingOnTimer) OnTimer(ctx sys.Ctx, name string) {
	ctx.Send(n.peer, msg(1))
	ctx.SetTimer(name, 10)
}

func (n *pingOnTimer) OnMessage(sys.Ctx, sys.Addr, []byte) {
	n.received++
}

func TestPausedNodeDefersThenReceivesBurst(t *testing.T) {
	made := map[sys.Addr]*pingOnTimer{}
	s := newSim(testConfig(1), ids(0, 1),
		stable(made, func(id sys.Addr) *pingOnTimer {
			return &pingOnTimer{peer: other(id)}
		}))
	start(s)

	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}
	before := made[n(0)].received

	s.Submit(s.Now(), Pause{Machine: n(0), Duration: 100})
	if err := s.RunUntil(140); err != nil {
		t.Fatal(err)
	}
	if made[n(0)].received != before {
		t.Fatalf("paused node received %d messages while frozen",
			made[n(0)].received-before)
	}

	if err := s.RunUntil(160); err != nil {
		t.Fatal(err)
	}
	if made[n(0)].received <= before {
		t.Fatal("deferred messages were never delivered after resume")
	}
}

func TestSecondCrashDoesNotStrandPendingRestart(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	start(s)

	s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 100}) // restart scheduled for t=100
	if err := s.Step(1); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Crashed {
		t.Fatalf("status = %v, want Crashed", got)
	}

	s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 0}) // crash again while down
	if err := s.Step(1); err != nil {
		t.Fatal(err)
	}

	if err := s.RunUntil(200); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Healthy {
		t.Fatalf("status at t=200 = %v, want Healthy (second crash stranded "+
			"the pending restart)", got)
	}
}

func TestRestartFaultRunsFullRestartPath(t *testing.T) {
	made := map[sys.Addr]*bootRecorder{}
	s := newSim(testConfig(1), ids(0, 1),
		stable(made, func(sys.Addr) *bootRecorder { return &bootRecorder{} }))
	start(s)

	s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 0}) // stays down
	if err := s.RunUntil(10); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Crashed {
		t.Fatalf("status = %v, want Crashed", got)
	}

	s.Submit(s.Now(), Restart{Machine: n(0)})
	if err := s.RunUntil(20); err != nil {
		t.Fatal(err)
	}

	if got := s.Status(n(0)); got != Healthy {
		t.Fatalf("status = %v, want Healthy", got)
	}
	if made[n(0)].boots != 2 {
		t.Fatalf("OnRestart called %d times, want 2", made[n(0)].boots)
	}
}

func TestRestartOfHealthyNodeIsTracedNotFatal(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	start(s)

	s.Submit(s.Now(), Restart{Machine: n(0)}) // node 0 is up
	if err := s.RunUntil(10); err != nil {
		t.Fatal(err)
	}
	if got := s.Status(n(0)); got != Healthy {
		t.Fatalf("status = %v, want Healthy", got)
	}

	// Refused, with a record
	if got := droppedOrRefused(s, "not down"); got != 1 {
		t.Fatalf("restart of a healthy node left %d refused records, want 1", got)
	}
}

type randRecorder struct {
	draws []int64
}

func (n *randRecorder) OnStart(ctx sys.Ctx) {
	n.draws = append(n.draws, ctx.Rand().Int64N(1<<40))
}

func (n *randRecorder) OnMessage(sys.Ctx, sys.Addr, []byte) {}
func (n *randRecorder) OnTimer(sys.Ctx, string)             {}

func TestRestartReseedsAndKeepsOneStream(t *testing.T) {
	made := map[sys.Addr]*randRecorder{}
	s := newSim(testConfig(7), ids(0, 1),
		stable(made, func(_ sys.Addr) *randRecorder {
			return &randRecorder{}
		}))
	start(s)

	for range 3 {
		s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 10})
		if err := s.RunUntil(s.Now() + 50); err != nil {
			t.Fatal(err)
		}
	}

	n := made[n(0)]
	if len(n.draws) != 4 {
		t.Fatalf("got %d boots, want 4", len(n.draws))
	}
	seen := map[int64]bool{}
	for i, d := range n.draws {
		if seen[d] {
			t.Fatalf("draw %d repeated (%d): restart did not reseed", i, d)
		}
		seen[d] = true
	}
}

type selfRand struct {
	draw int64
}

func (n *selfRand) OnStart(ctx sys.Ctx) {
	n.draw = ctx.Rand().Int64N(1 << 40)
}
func (n *selfRand) OnMessage(sys.Ctx, sys.Addr, []byte) {}
func (n *selfRand) OnTimer(sys.Ctx, string)             {}

// Dense ids hide id/index confusion, since there they're equal. {5,7,9} catches
// it across streams, links and rules.
func TestNonDenseNodeIDs(t *testing.T) {
	machines := ids(5, 7, 9)
	made := map[sys.Addr]*selfRand{}
	s := newSim(testConfig(3), machines,
		stable(made, func(sys.Addr) *selfRand { return &selfRand{} }))
	start(s)

	seen := map[int64]sys.Addr{}
	for _, id := range machines {
		d := made[id].draw
		if other, dup := seen[d]; dup {
			t.Fatalf("nodes %s and %s share an RNG stream", other, id)
		}
		seen[d] = id
	}

	s.network.partition(ids(5), ids(7, 9))
	if s.network.reachable(n(5), n(7)) {
		t.Error("partition did not block 5->7")
	}
	if !s.network.reachable(n(7), n(9)) {
		t.Error("partition wrongly blocked 7->9")
	}
	s.network.heal(0)
	if !s.network.reachable(n(5), n(7)) {
		t.Error("heal did not restore 5->7")
	}
}

type selfSender struct{}

func (selfSender) OnStart(ctx sys.Ctx) {
	ctx.Send(ctx.Self(), msg(1))
}
func (selfSender) OnMessage(sys.Ctx, sys.Addr, []byte) {}
func (selfSender) OnTimer(sys.Ctx, string)             {}

// A process may send to itself, over its machine's loopback: no delay, and no
// rule blocks it, not even Isolate.
func TestSelfSendUsesLoopback(t *testing.T) {
	cfg := delayedConfig(1, 40)
	s := newSim(cfg, ids(0), func(sys.Addr) sys.Program { return selfSender{} })
	s.Submit(0, Isolate{Machine: n(0)})
	if err := s.RunUntil(10); err != nil {
		t.Fatal(err)
	}
	got := recs(s).filter(isDelivery)
	if len(got) != 1 || got[0].At > 1 {
		t.Fatalf("self-sends delivered %+v, want one at once", got)
	}
}

func TestFaultScheduleIsDeterministic(t *testing.T) {
	run := func() (uint64, uint64) {
		made := map[sys.Addr]*pingOnTimer{}
		cfg := testConfig(99)
		cfg.net = &LinkConfig{
			Delay:   DelaySpec{Kind: DelayUniform, Base: 5, Spread: 20},
			LossPPM: 50_000,
			DupPPM:  10_000,
		}
		s := newSim(cfg, ids(0, 1),
			stable(made, func(id sys.Addr) *pingOnTimer {
				return &pingOnTimer{peer: other(id)}
			}))
		start(s)

		s.Submit(100, Crash{Machine: n(0), Downtime: 50})
		s.Submit(300, Pause{Machine: n(1), Duration: 100})
		s.Submit(500, Partition{A: ids(0), B: ids(1)})
		s.Submit(700, Heal{Rule: 0})
		s.Submit(900, Crash{Machine: n(1), Downtime: 100})
		s.Submit(900, VolumeWipe{Name: "n1"})

		if err := s.RunUntil(2000); err != nil {
			t.Fatal(err)
		}
		return s.Hash(), s.EventCount()
	}

	h1, e1 := run()
	h2, e2 := run()

	if h1 != h2 {
		t.Fatalf("hash differs across runs: %016x vs %016x", h1, h2)
	}
	if e1 != e2 {
		t.Fatalf("event count differs across runs: %d vs %d", e1, e2)
	}
}

func TestDifferentSeedsDiverge(t *testing.T) {
	run := func(seed uint64) uint64 {
		made := map[sys.Addr]*pingOnTimer{}
		cfg := testConfig(seed)
		cfg.net = &LinkConfig{
			Delay:   DelaySpec{Kind: DelayUniform, Base: 5, Spread: 20},
			LossPPM: 100_000,
		}
		s := newSim(cfg, ids(0, 1),
			stable(made, func(id sys.Addr) *pingOnTimer {
				return &pingOnTimer{peer: other(id)}
			}))
		start(s)
		if err := s.RunUntil(1000); err != nil {
			t.Fatal(err)
		}
		return s.Hash()
	}

	if run(1) == run(2) {
		t.Fatal("different seeds produced the same hash")
	}
}

func TestSyncDoesNotCoverLaterWrites(t *testing.T) {
	s := newSim(testConfig(1), ids(0),
		func(id sys.Addr) sys.Program {
			return effectHandler{
				onRestart: func(c sys.Ctx) {
					c.Volume("data").Put("k", []byte("durable"))
					c.Volume("data").Sync()
					c.Volume("data").Put("k", []byte("not durable"))
				},
			}
		})
	start(s)

	// Crash without a wipe: everything written since the last Sync is lost.
	s.Submit(s.Now(), Crash{Machine: n(0), Downtime: 0}) // stays down
	if err := s.RunUntilQuiescent(); err != nil {
		t.Fatal(err)
	}

	got, ok := s.Volume("n0").Get("k")
	if !ok {
		t.Fatal("the synced write did not survive the crash")
	}
	if string(got) != "durable" {
		t.Fatalf("after the crash k is %q; the write that came after the Sync "+
			"was never durable and should have rolled back", got)
	}
}

type counterSender struct {
	peer sys.Addr
	next int64
	got  []int64
}

func (n *counterSender) OnStart(ctx sys.Ctx) {
	if n.peer != "" {
		ctx.SetTimer("t", 10)
	}
}

func (n *counterSender) OnTimer(ctx sys.Ctx, name string) {
	n.next++
	ctx.Send(n.peer, msg(n.next))
	ctx.SetTimer(name, 10)
}

func (n *counterSender) OnMessage(_ sys.Ctx, _ sys.Addr, msg []byte) {
	n.got = append(n.got, msgN(msg))
}

// node 0 is paused, node 1 keeps sending. a message that lands exactly at
// resume time must not be delivered before the ones that waited.
func TestResumeKeepsLinkFIFO(t *testing.T) {
	made := map[sys.Addr]*counterSender{}
	s := newSim(delayedConfig(1, 10), ids(0, 1),
		stable(made, func(id sys.Addr) *counterSender {
			if id == n(0) {
				return &counterSender{}
			}
			return &counterSender{peer: n(0)}
		}))
	start(s)

	if err := s.RunUntil(50); err != nil {
		t.Fatal(err)
	}
	s.Submit(s.Now(), Pause{Machine: n(0), Duration: 100}) // send at 140 lands at 150, the resume time
	if err := s.RunUntil(300); err != nil {
		t.Fatal(err)
	}

	got := made[n(0)].got
	for i := 1; i < len(got); i++ {
		if got[i] <= got[i-1] {
			t.Fatalf("reordered after resume: %v", got)
		}
	}
}

func (*bootRecorder) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (twoPhaseWriter) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*pingOnTimer) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*randRecorder) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*selfRand) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (selfSender) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (*counterSender) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}
