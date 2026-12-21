package sim

import (
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/sys"
)

var (
	ErrMaxEvents = errors.New("reached max events")

	// ErrProgramFault is a panic or API misuse inside a program. The failure
	// has a seed and can shrink.
	ErrProgramFault = errors.New("program fault")

	// ErrHarnessPanic is a panic in an observer, an invariant, an input's
	// apply or a Loader that returned nothing: a bug in the kernel or the
	// harness, never in the program under test.
	ErrHarnessPanic = errors.New("harness panic")
)

type Config struct {
	Seed      uint64
	MaxEvents uint64 // hard cap; guards runaway zero-delay loops; 0 is none

	// Loader builds the program every process runs. Required.
	Loader Loader

	// Observers get every record, in order. The run hash is computed
	// whatever they are, so attaching one never changes a run.
	Observers []Observer

	// HashState folds every StateDigester into the hash after each step.
	HashState bool

	// StateRecs emits a state record when a StateReporter's string changes.
	StateRecs bool

	// OnFault says what a program fault means: FailRun, the default, or
	// KillProcess.
	OnFault FaultPolicy
}

func (c Config) String() string {
	return fmt.Sprintf("sim maxevents=%d hashstate=%t staterecs=%t",
		c.MaxEvents, c.HashState, c.StateRecs)
}

// Sim is the kernel. It starts empty: the world arrives as Boot, Link and
// VolumeCreate inputs. A Sim belongs to one goroutine.
type Sim struct {
	now     Time
	cfg     Config
	seq     uint64
	current uint64 // Seq of the event being executed, for Parent linking
	parent  uint64 // Parent of the event being executed, for records
	events  uint64
	inStep  bool
	err     error // the error that ended the run; every later run call returns it.
	stepErr error // a fault inside an input's apply, for dispatch to return

	observerErr error // the first observer panic; it ends the run.

	queue   eventQueue
	streams *streams
	loader  Loader
	log     []LoggedInput

	network *Network
	effects Effects

	machines map[sys.Addr]*machine
	order    []sys.Addr         // machines in boot order
	volumes  map[string]*volume // by name

	nextPid uint64
	procs   map[uint64]*proc   // live processes by pid
	byAddr  map[sys.Addr]*proc // live processes by address
	plist   []*proc            // every process ever, in pid order; dead ones are skipped
	outside map[uint64]*flow   // flows from the outside, by destination pid

	invariants []Invariant

	observers []Observer
	hash      runHash
	records   uint64            // records emitted, for Record.N
	lastState map[uint64]string // last state record per pid, for StateRecs

	buggifyOn    map[string]bool // points on for this run, set by a Buggify input
	buggifySeen  map[string]int  // times the code reached this point
	buggifyFired map[string]int  // visits that took the bad path
}

// New makes an empty simulator. It panics without a Loader.
func New(cfg Config) *Sim {
	if cfg.Loader == nil {
		panic("sim: Config.Loader is nil")
	}
	s := &Sim{
		cfg:      cfg,
		streams:  newStreams(cfg.Seed),
		loader:   cfg.Loader,
		machines: map[sys.Addr]*machine{},
		volumes:  map[string]*volume{},
		procs:    map[uint64]*proc{},
		byAddr:   map[sys.Addr]*proc{},
		outside:  map[uint64]*flow{},

		observers: slices.Clone(cfg.Observers),
		hash:      newRunHash(),
		lastState: map[uint64]string{},

		buggifyOn:    map[string]bool{},
		buggifySeen:  map[string]int{},
		buggifyFired: map[string]int{},
	}
	s.network = newNetwork(func(m sys.Addr) map[string]string {
		if n, ok := s.machines[m]; ok {
			return n.boot.Labels
		}
		return nil
	})
	return s
}

// machine finds a machine for an input, or refuses the input.
func (s *Sim) machine(m sys.Addr, what string) *machine {
	n, ok := s.machines[m]
	if !ok {
		s.refuse("", what, "no such machine "+string(m))
		return nil
	}
	return n
}

// refuse records a world-state failure. The run goes on.
func (s *Sim) refuse(proc, what, reason string) {
	s.emit(Record{Kind: RecRefused, Proc: proc, Name: what, Detail: reason})
}

func (s *Sim) pushTimer(p *proc, name string, at Time, token uint64) uint64 {
	return s.push(Event{
		At: at, Kind: EvTimer, Pid: p.pid, Target: p.addr, DstID: p.ident,
		Token: token, Name: name,
	})
}

// Run modes.

// RunUntil runs every event with At <= t, then sets now to max(now, t).
func (s *Sim) RunUntil(t Time) error {
	for {
		if s.err != nil {
			return s.err
		}
		next, ok := s.queue.Peek()
		if !ok || next.At > t {
			s.now = max(s.now, t) // time passed even though nothing happened; never back
			return nil
		}
		if _, err := s.run(); err != nil {
			return err
		}
	}
}

// Step runs at most n steps, and returns nil if the queue empties first.
func (s *Sim) Step(n int) error {
	for range n {
		ran, err := s.run()
		if err != nil {
			return err
		}
		if !ran {
			return nil // ran out early; not an error
		}
	}
	return s.err
}

func (s *Sim) RunUntilQuiescent() error {
	for {
		ran, err := s.run()
		if err != nil {
			return err
		}
		if !ran {
			return nil
		}
	}
}

// Next is the time of the next event in the queue, and false when the queue
// is empty. It only reads, so a caller can bound a run by steps and by time.
func (s *Sim) Next() (Time, bool) {
	e, ok := s.queue.Peek()
	return e.At, ok
}

func (s *Sim) Now() Time {
	return s.now
}

func (s *Sim) Hash() uint64 {
	return s.hash.sum
}

func (s *Sim) EventCount() uint64 {
	return s.events
}

// Machines lists every machine, in boot order.
func (s *Sim) Machines() []sys.Addr {
	return slices.Clone(s.order)
}

func (s *Sim) Up(id sys.Addr) bool {
	return s.node(id).status == Healthy
}

// Workload is a random stream for the harness, to vary when clients act.
// Draw from it only inside a callback, so the draw order is the event order.
func (s *Sim) Workload() Rand {
	return s.streams.workload
}

func (s *Sim) Program(a sys.Addr) sys.Program {
	if p := s.byAddr[a]; p != nil {
		return p.prog
	}
	return nil
}

func (s *Sim) Volume(name string) sys.VolumeReader {
	v, ok := s.volumes[name]
	if !ok {
		return nil
	}
	return storeReader{v.store}
}

// Status reports whether a machine is healthy, crashed or paused. Up() only
// distinguishes healthy from everything else.
func (s *Sim) Status(id sys.Addr) Status {
	return s.node(id).status
}

func (s *Sim) node(id sys.Addr) *machine {
	m, ok := s.machines[id]
	if !ok {
		panic(fmt.Sprintf("sim: machine %s does not exist in sim", id))
	}
	return m
}

// push is the ONLY function that inserts into the heap. It stamps Seq and
// Parent; everything kind-specific is stamped by the caller.
func (s *Sim) push(e Event) uint64 {
	if e.At < s.now {
		panic(fmt.Sprintf("sim: schedule at %d before now %d (kind=%v)", e.At, s.now, e.Kind))
	}
	s.seq++
	e.Seq = s.seq
	e.Parent = s.current
	heap.Push(&s.queue, e)
	return e.Seq
}

// requeue re-inserts a deferred event at the resume time.
//
// It takes a FRESH Seq. Order among the backlog was originally (At, Seq),
// but resume collapses every At to now, so the old Seq alone would reorder
// them. The deferred slice is already in correct pop order, so re-pushing in
// slice order with new increasing Seqs is what actually preserves it.
// Requeued puts them before events already in the queue at now, like a
// message sent during the pause that lands exactly at resume time.
func (s *Sim) requeue(e Event) {
	e.At = s.now
	e.Requeued = true
	s.seq++
	e.Seq = s.seq // Parent stays: the cause is still the original sender
	heap.Push(&s.queue, e)
}

// run runs one step. false if the queue is empty.
func (s *Sim) run() (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	if s.queue.Len() == 0 {
		return false, nil
	}
	if s.cfg.MaxEvents > 0 && s.events >= s.cfg.MaxEvents {
		return false, ErrMaxEvents
	}

	evt := heap.Pop(&s.queue).(Event)
	if evt.At < s.now {
		panic(fmt.Sprintf("sim: popped event at: %d is before now: %d", evt.At, s.now))
	}
	s.events++
	s.now = evt.At
	s.current, s.parent = evt.Seq, evt.Parent
	s.inStep = true
	defer func() {
		s.current, s.parent = 0, 0
		s.inStep = false
	}()

	err := s.dispatch(evt)
	if err == nil {
		s.endStep()
		err = s.runInvariants()
	}
	if s.observerErr != nil {
		err = s.observerErr
	}
	if err != nil {
		s.err = err
	}
	return true, err
}

// dispatch handles one popped event: applies an input, drops or defers it, or
// runs one turn. 3.3.
func (s *Sim) dispatch(evt Event) error {
	s.stepErr = nil
	switch evt.Kind {
	case EvInput:
		s.emit(Record{Kind: RecInput, Name: evt.In.String()})
		if err := s.guard(ErrHarnessPanic, "", func() { evt.In.apply(s) }); err != nil {
			return err
		}
		return s.stepErr

	case EvRestart:
		m := s.machines[evt.Target]
		if m.status != Crashed || m.downToken != evt.Epoch {
			s.dropped(evt, "restart superseded")
			return nil
		}
		s.reboot(m)
		return s.stepErr

	case EvResume:
		if !s.resume(s.machines[evt.Target], evt.Token) {
			s.dropped(evt, "resume superseded")
		}
		return nil
	}

	src, dst := machineOf(evt.Source), machineOf(evt.Target)
	if evt.Target == sys.Outside {
		switch {
		case evt.Conn != s.network.link(src, dst).epoch:
			s.dropped(evt, "connection reset")
		case !s.network.reachable(src, dst):
			s.dropped(evt, "partitioned in flight")
		default:
			s.emit(Record{Kind: RecOutsideReceived, Peer: evt.SrcID, Data: evt.Data})
		}
		return nil
	}

	p := s.procs[evt.Pid]

	// reasons the event won't run, the first match gives the reason. 3.3.
	switch {
	case p == nil:
		// The process died, and maybe its address came back as a new one.
		s.dropped(evt, "process gone")
		return nil

	case evt.Kind == EvDeliver && evt.Conn != s.network.link(src, dst).epoch:
		// The connection was reset while this was on the wire.
		s.dropped(evt, "connection reset")
		return nil

	case evt.Kind == EvDeliver && !s.network.reachable(src, dst):
		// Partition formed while this was on the wire.
		s.dropped(evt, "partitioned in flight")
		return nil

	case evt.Kind == EvTimer && evt.Token != p.timers[evt.Name]:
		s.dropped(evt, "timer superseded")
		return nil

	case p.m.status == Paused:
		p.m.deferred = append(p.m.deferred, evt)
		s.emit(Record{Kind: RecDeferred, Proc: evt.DstID, Name: evt.Kind.name()})
		return nil
	}

	if err := s.turn(p, evt); err != nil {
		return err
	}
	return s.stepErr
}

// machineOf is the machine part of an address: n0 for n0/x#1. The outside is
// its own endpoint.
func machineOf(a sys.Addr) sys.Addr {
	if i := strings.IndexByte(string(a), '/'); i >= 0 {
		return a[:i]
	}
	return a
}

// dropped records an event that was popped but never ran, or a message that
// was never scheduled at all. A drop that leaves no record is the single thing
// that makes a failing run unreadable.
func (s *Sim) dropped(e Event, reason string) {
	s.emit(Record{Kind: RecDropped, Proc: e.DstID, Peer: e.SrcID, Name: e.Kind.name(), Detail: reason})
}

// emit stamps a record and hands it to the hash and the observers.
func (s *Sim) emit(r Record) {
	r.N = s.records
	s.records++
	r.At = s.now
	if r.Event == 0 {
		r.Event, r.Parent = s.current, s.parent
	}
	if r.Kind.Hashed() {
		s.hash.record(&r)
	}
	for _, o := range s.observers {
		s.observe(o, r)
	}
}

// observe hands r to one observer. A panic there is a harness bug: it stops
// the run with ErrHarnessPanic at the end of the step, whatever OnFault says.
func (s *Sim) observe(o Observer, r Record) {
	defer func() {
		if x := recover(); x != nil && s.observerErr == nil {
			s.observerErr = fmt.Errorf("%w at t=%d #%d in an observer: %v", ErrHarnessPanic, s.now, s.current, x)
		}
	}()
	o.Observe(r)
}

// endStep closes a step: the step end record, then the state digests and the
// state records. 3.3 step 6.
func (s *Sim) endStep() {
	s.emit(Record{Kind: RecStepEnd})
	s.foldState()
	s.reportStates()
}

// guard runs a call the harness or the kernel makes. A panic becomes a run
// error of the given kind, so it gets a seed, a plan and a trace like any
// other failure. who names what the call was about.
func (s *Sim) guard(kind error, who string, call func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w at t=%d #%d on %s: %v", kind, s.now, s.current, who, r)
		}
	}()
	call()
	return nil
}

// drain applies the turn's effects in the order the program emitted them.
//
// Nothing in apply may emit further effects: the loop bounds are fixed at
// entry, so an append here would be silently dropped.
func (s *Sim) drain(p *proc) {
	n := len(s.effects.buf)
	for i := range s.effects.buf {
		s.apply(p, &s.effects.buf[i])
		if s.stepErr != nil {
			return
		}
	}
	if len(s.effects.buf) != n {
		panic("sim: effects appended during drain")
	}
}

func (s *Sim) apply(p *proc, ef *Effect) {
	m := p.m
	switch ef.Kind {
	case EfPut:
		v := p.mounts[ef.Name]
		v.store.Put(ef.Key, ef.Value)
		v.cache = m.name // the page cache of the writer's machine.
		s.emit(Record{Kind: RecWrite, Proc: p.ident, Name: v.name + "/" + ef.Key})
	case EfSync:
		v := p.mounts[ef.Name]
		v.store.Sync()
		v.cache = ""
		s.emit(Record{Kind: RecSync, Proc: p.ident, Name: v.name})
	case EfCancelTimer:
		p.timers[ef.Name]++ // a new token makes the pending fire stale
		s.emit(Record{Kind: RecTimerCancelled, Proc: p.ident, Name: ef.Name})
	case EfSetTimer:
		// A new token first, so an earlier fire for this name goes stale.
		// That makes SetTimer reset rather than stack, which is what Raft
		// wants from every AppendEntries.
		p.timers[ef.Name]++
		at := s.now.Add(ef.After)
		s.pushTimer(p, ef.Name, at, p.timers[ef.Name])
		s.emit(Record{Kind: RecTimerSet, Proc: p.ident, Name: ef.Name, Detail: "at=" + strconv.FormatInt(int64(at), 10)})
	case EfSend:
		s.send(p.addr, p.ident, ef.To, ef.Data)
	case EfDelete:
		v := p.mounts[ef.Name]
		v.store.Delete(ef.Key)
		v.cache = m.name
		s.emit(Record{Kind: RecDelete, Proc: p.ident, Name: v.name + "/" + ef.Key})
	case EfCreateVolume:
		s.createVolume(ef.Name)
	case EfDeleteVolume:
		s.deleteVolume(p, ef.Name)
	case EfSpawn:
		s.spawn(p, ef)
	case EfKill:
		s.killEffect(p, ef.To)
	default:
		panic(fmt.Sprintf("sim: unknown effect kind %v", ef.Kind))
	}
}

func (s *Sim) send(from sys.Addr, src string, to sys.Addr, data []byte) {
	// Resolve the address now, to a live pid. A message to nobody is
	// dropped, and the sender learns it only from a timeout.
	dst := string(sys.Outside)
	var pid uint64
	if to != sys.Outside {
		q := s.byAddr[to]
		if q == nil {
			s.emit(Record{Kind: RecSent, Proc: src, Peer: string(to), Data: data})
			s.emit(Record{Kind: RecDropped, Peer: src, Name: "deliver", Detail: "no such address"})
			return
		}
		dst, pid = q.ident, q.pid
	}
	s.emit(Record{Kind: RecSent, Proc: src, Peer: dst, Data: data})

	fm, tm := machineOf(from), machineOf(to)
	cfg := s.network.config(fm, tm)
	l := s.network.link(fm, tm)

	// Count the message on its flow, then take all its draws from its own
	// stream, every time and in this order: loss, duplication, the delay of
	// each copy. They are a pure function of the seed, the flow and the
	// message's number, so nothing elsewhere in the run can shift them.
	f := s.flow(s.byAddr[from], from, pid)
	if f.epoch != l.epoch {
		*f = flow{epoch: l.epoch} // a reset: the old cursor is for messages that are gone
	}
	f.count++
	r := s.streams.message(src, dst, f.count)
	loss := r.Int64N(1_000_000) < int64(cfg.LossPPM)
	dup := r.Int64N(1_000_000) < int64(cfg.DupPPM)
	first, second := cfg.Delay.Sample(r), cfg.Delay.Sample(r)

	base := Event{At: s.now, Kind: EvDeliver, Source: from, Target: to, SrcID: src, DstID: dst}

	if !s.network.reachable(fm, tm) {
		s.dropped(base, "unreachable at send")
		return
	}
	if loss {
		s.dropped(base, "loss")
		return
	}
	base.Data, base.Pid, base.Conn = data, pid, l.epoch
	s.deliver(base, f, cfg, first)
	if dup {
		s.deliver(base, f, cfg, second)
		s.emit(Record{Kind: RecDuplicated, Proc: src, Peer: dst})
	}
}

// flow is the traffic from one process to another: its message count and its
// FIFO cursor. Two flows on one link don't order each other.
type flow struct {
	count       uint64
	lastArrival Time   // FIFO cursor
	epoch       uint64 // the link's connection epoch it was last used in
}

// flow gives the flow from sender p (nil for the outside) to pid. A flow dies
// with either pid: a new pid is a new key, so it starts a new flow.
func (s *Sim) flow(p *proc, from sys.Addr, pid uint64) *flow {
	flows := s.outside
	if from != sys.Outside {
		flows = p.flows
	}
	f, ok := flows[pid]
	if !ok {
		f = &flow{}
		flows[pid] = f
	}
	return f
}

// deliver pushes one copy of a message, delay after now.
func (s *Sim) deliver(e Event, f *flow, cfg LinkConfig, delay Duration) {
	at := s.now.Add(delay)

	// In FIFO the ordering is preserved. The cursor is kept up to date while
	// reordering too, so when FIFO comes back on, new messages still go after
	// the ones in flight.
	if !cfg.Reorder {
		at = max(at, f.lastArrival+1)
	}
	f.lastArrival = max(f.lastArrival, at)

	e.At = at
	s.push(e)
}

// View gives a read-only view of a live process, for StateString and the
// other optional interfaces of sys. nil if it is not live.
func (s *Sim) View(a sys.Addr) sys.View {
	p := s.byAddr[a]
	if p == nil {
		return nil
	}
	return view{sim: s, p: p}
}

// foldState mixes process state into the hash, catching two runs with an
// identical record stream but divergent state. Expensive: off by default.
func (s *Sim) foldState() {
	if !s.cfg.HashState {
		return
	}
	b := s.hash.buf[:0]
	for _, p := range s.live() { // pid order, not map order
		d, ok := p.prog.(sys.StateDigester)
		if !ok {
			continue
		}
		b = append(b, 0xFE)
		b = appendString(b, p.ident)
		mark := len(b)
		b = binary.LittleEndian.AppendUint64(b, 0) // length, filled in below
		b = d.AppendDigest(view{s, p}, b)
		binary.LittleEndian.PutUint64(b[mark:], uint64(len(b)-mark-8))
	}
	for _, id := range s.order { // boot order
		if s.machines[id].status == Crashed {
			// Down. There is no volatile state to fold, and that absence is
			// itself part of the run: fold a marker so a down machine and a
			// live one with empty state hash differently.
			b = append(b, 0xFD)
			b = appendString(b, string(id))
		}
	}
	s.hash.write(b)
	s.hash.buf = b
}

// live returns the live processes in pid order. It drops the dead from plist
// as it goes, so plist stays about as long as the live set.
func (s *Sim) live() []*proc {
	kept := s.plist[:0]
	for _, p := range s.plist {
		if !p.dead {
			kept = append(kept, p)
		}
	}
	clear(s.plist[len(kept):])
	s.plist = kept
	return kept
}

// reportStates emits a state record for every live process whose state
// string changed since the last one it emitted. A new pid has no last
// string.
func (s *Sim) reportStates() {
	if !s.cfg.StateRecs {
		return
	}
	for _, p := range s.live() {
		r, ok := p.prog.(sys.StateReporter)
		if !ok {
			continue
		}
		st := r.StateString(view{s, p})
		if last, seen := s.lastState[p.pid]; seen && last == st {
			continue
		}
		s.lastState[p.pid] = st
		s.emit(Record{Kind: RecState, Proc: p.ident, Detail: st})
	}
}

// States returns what every live process believes, and "down" for each down
// machine, for assertions and for printing on failure. Processes whose
// program is no StateReporter are left out.
func (s *Sim) States() map[sys.Addr]string {
	out := map[sys.Addr]string{}
	for _, id := range s.order {
		if s.machines[id].status == Crashed {
			out[id] = "down"
		}
	}
	for _, p := range s.live() {
		if r, ok := p.prog.(sys.StateReporter); ok {
			out[p.addr] = r.StateString(view{s, p})
		}
	}
	return out
}

func (s *Sim) StatesString() string {
	var b strings.Builder
	states := s.States()
	for _, a := range slices.Sorted(maps.Keys(states)) {
		fmt.Fprintf(&b, "  %s: %s\n", a, states[a])
	}
	return b.String()
}
