// A partitioned node keeps running: its timers fire, its state machine advances,
// it just can’t reach anyone. A paused node is frozen: no timers fire while paused,
// then they all fire at once on resume. Different bugs. Don’t confuse them while reading a trace.

package sim

import (
	"fmt"

	"github.com/alipourhabibi/detsim/sys"
)

/*
Crash:
- volatile state is discarded
- pending timers cancel
- message in flight toward node are dropped
- message in flight from node are kept

Restart:
- node reconstruct from durable storage
- fresh volatile state
- restart delay
- occasionally wipe durable storage

Pause:
- node keeps everything, just do not respond
- then resume with lots of stale message waiting
- best for split brain bugs

Clock skew:
- nodes disagree about the time
- clock drifts, jump when NTP corrects and can go backwards
- each node a clock offset and a drift rate, so node.Now() differs from simulator time.

Fault scheduling:
- scripted: exactly at certain t a crash/pause/partition/... happens
- random from seed: fault injector draws from RNG.
Bias the random schedules towards interesting moments, for example leader election
in raft rather than idle times or ...
This is intuition behind FoundationDB's BUGGIFY.
Lets the protocol code itself mark the dangerous points.
*/

/*
 Build

Durable per-node storage. Crash, restart (with configurable downtime and optional disk loss),
and pause. A fault injector that can run scripted or seeded-random.

Acceptance: a scripted fault sequence produces an identical trace across runs and across processes.
You can articulate, in a written comment, your durable/volatile split and your partition-healing semantics.
*/

type Status uint8

const (
	Healthy Status = iota
	Crashed
	Paused
)

func (s Status) String() string {
	switch s {
	case Healthy:
		return "Healthy"
	case Crashed:
		return "Crashed"
	case Paused:
		return "Paused"
	}
	return fmt.Sprintf("Status Unknown(%d)", uint8(s))
}

// machine is a computer: a root process, a clock offset, labels and a place in
// the network. Its processes are a tree under the root.
type machine struct {
	name        sys.Addr
	boot        Boot // what every restart runs again
	status      Status
	incarnation uint64 // 1 on first boot, +1 on every restart.
	ident       string // name@incarnation, the prefix of its processes' identities
	clock       nodeClock
	storage     Store // its one volume until volumes are named
	root        *proc // nil while down

	// downToken goes up on every crash. A timed restart carries the token of
	// its crash, so a manual Restart in between makes it stale.
	downToken uint64

	// deferred holds events popped while paused, replayed on resume in the
	// order they were popped.
	deferred   []Event
	pauseToken uint64
}

// nodeClock is a machine's clock: sim time plus a fixed offset from its Boot.
type nodeClock struct {
	offset Duration // fixed disagreement with sim time
}

func (c nodeClock) now(simNow Time) Time {
	return simNow.Add(c.offset)
}

// identity is the address with the incarnation after the machine segment:
// n0@2.
func identity(machine sys.Addr, incarnation uint64) string {
	return fmt.Sprintf("%s@%d", machine, incarnation)
}

// boot makes a machine for b. start brings it up.
func (s *Sim) bootMachine(b Boot) *machine {
	m := &machine{
		name:        b.Name,
		boot:        b,
		incarnation: 1,
		ident:       identity(b.Name, 1),
		clock:       nodeClock{offset: b.Skew},
		storage:     s.volume(string(b.Name)),
	}
	s.machines[b.Name] = m
	s.order = append(s.order, b.Name)
	return m
}

// startRoot loads the machine's root program and pushes its start event. If
// the image can't load, the machine stays down until a Restart.
func (s *Sim) startRoot(m *machine) {
	m.status = Healthy
	root, why := s.newProc(m, nil, m.name, m.ident, m.boot.Image, m.boot.Args)
	if root == nil {
		if why != "" {
			s.refuse(m.ident, "start", why)
		}
		m.status = Crashed
		return
	}
	m.root = root
}

// reboot brings a down machine back: a new incarnation, a fresh program, and
// OnStart.
func (s *Sim) reboot(m *machine) {
	m.incarnation++
	m.ident = identity(m.name, m.incarnation)
	s.emit(Record{Kind: RecRestarted, Proc: m.ident, Name: string(m.name)})
	s.startRoot(m)
}

// crash is power loss: the Crash input and CrashMachine both. why goes in the
// record.
func (s *Sim) crash(name sys.Addr, downtime Duration, why string) {
	m := s.machines[name]
	if m.status == Crashed {
		s.refuse(m.ident, "crash", "already down")
		return
	}
	s.emit(Record{Kind: RecMachineCrash, Proc: m.ident, Name: string(name), Detail: why})
	s.down(m, "crash")
	if lost := m.storage.Rollback(); lost > 0 {
		s.emit(Record{Kind: RecRollback, Proc: m.ident, Name: string(name), Detail: fmt.Sprintf("%d keys lost", lost)})
	}
	if downtime > 0 {
		// carries the down token: a manual Restart in between makes this
		// one stale.
		s.push(Event{At: s.now.Add(downtime), Kind: EvRestart, Target: name, DstID: m.ident, Epoch: m.downToken})
	}
}

// down takes a machine down: every process dies in death order, nobody is
// told, and what waited on a pause is dropped. Writes are the caller's to
// keep or roll back. why is the exit reason in the records.
func (s *Sim) down(m *machine, why string) {
	m.downToken++
	if m.root != nil {
		s.kill(m.root, why, sys.Exit{}, false)
	}
	m.root = nil
	m.status = Crashed
	held := m.deferred
	m.deferred = nil
	for _, e := range held {
		s.dropped(e, "process gone")
	}
}

// pause freezes the machine and returns a token identifying this pause, for a
// timed resume. false if it is not up.
func (m *machine) pause() (uint64, bool) {
	if m.status != Healthy {
		return 0, false // a down machine has nothing to freeze
	}
	m.pauseToken++
	m.status = Paused
	return m.pauseToken, true
}

// resume unfreezes m and requeues what waited. token 0 resumes any pause;
// another token only the pause it came from. false if it is not paused.
func (s *Sim) resume(m *machine, token uint64) bool {
	if m.status != Paused || (token != 0 && token != m.pauseToken) {
		return false
	}
	m.status = Healthy
	held := m.deferred
	m.deferred = nil
	s.emit(Record{Kind: RecResumed, Name: string(m.name)})
	for _, e := range held {
		s.requeue(e)
	}
	return true
}
