package sim

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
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

	queue   eventQueue
	streams *streams
	loader  Loader
	log     []LoggedInput

	network *Network
	effects Effects

	machines map[sys.Addr]*node
	order    []sys.Addr       // machines in boot order
	volumes  map[string]Store // by name

	invariants []Invariant

	observers []Observer
	hash      runHash
	records   uint64            // records emitted, for Record.N
	lastState map[string]string // last state record per identity, for StateRecs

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
		machines: map[sys.Addr]*node{},
		volumes:  map[string]Store{},

		observers: slices.Clone(cfg.Observers),
		hash:      newRunHash(),
		lastState: map[string]string{},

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

// volume gives the volume called name, made empty if it does not exist yet.
func (s *Sim) volume(name string) Store {
	st, ok := s.volumes[name]
	if !ok {
		st = NewMemStore()
		s.volumes[name] = st
	}
	return st
}

// machine finds a machine for an input, or refuses the input.
func (s *Sim) machine(m sys.Addr, what string) *node {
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

// load builds a machine's root program and pushes its start event. If the
// image can't load, the machine stays down until a Restart.
func (s *Sim) load(n *node) {
	var (
		prog sys.Program
		err  error
	)
	call := func() { prog, err = s.loader.Load(n.boot.Image, n.boot.Args) }
	if perr := s.guard(ErrProgramFault, Event{Target: n.id}, call); perr != nil {
		s.stepErr = perr
		return
	}
	if err == nil && prog == nil {
		s.stepErr = fmt.Errorf("%w: Load(%q) gave no program and no error", ErrHarnessPanic, n.boot.Image)
		return
	}
	if err != nil {
		s.refuse(n.ident, "start", err.Error())
		n.status = Crashed
		n.epoch++ // odd: down
		return
	}
	n.handler = prog
	s.push(Event{At: s.now, Kind: EvStart, Target: n.id, DstID: n.ident, Epoch: n.epoch})
}

// start brings up a machine that Boot just made.
func (s *Sim) start(n *node) {
	n.status, n.epoch = Healthy, 0
	s.load(n)
}

// reboot brings a down machine back: a new incarnation, a fresh program, and
// OnStart.
func (s *Sim) reboot(n *node) {
	n.reboot()
	n.rand.r = s.streams.proc(n.ident)
	s.emit(Record{Kind: RecRestarted, Proc: n.ident, Name: string(n.id)})
	s.load(n)
}

// crash is the Crash input and CrashMachine both. why goes in the record.
func (s *Sim) crash(id sys.Addr, downtime Duration, why string) {
	n := s.machines[id]
	held, lost, ok := n.crash()
	if !ok {
		s.refuse(n.ident, "crash", "already down")
		return
	}
	s.emit(Record{Kind: RecMachineCrash, Proc: n.ident, Name: string(id), Detail: why})
	for _, e := range held {
		s.dropped(e, "process gone")
	}
	if lost > 0 {
		s.emit(Record{Kind: RecRollback, Proc: n.ident, Name: string(id), Detail: fmt.Sprintf("%d keys lost", lost)})
	}
	if downtime > 0 {
		// the epoch is the down token: a manual Restart in between makes
		// this one stale.
		s.push(Event{At: s.now.Add(downtime), Kind: EvRestart, Target: id, DstID: n.ident, Epoch: n.epoch})
	}
}

// resume unfreezes n and requeues what waited. false if it is not paused, or
// token is from another pause.
func (s *Sim) resume(n *node, token uint64) bool {
	events, ok := n.resume(token)
	if !ok {
		return false
	}
	s.emit(Record{Kind: RecResumed, Name: string(n.id)})
	for _, e := range events {
		s.requeue(e)
	}
	return true
}

func (s *Sim) pushTimer(node sys.Addr, name string, at Time, token uint64) uint64 {
	n := s.machines[node]
	return s.push(Event{
		At: at, Kind: EvTimer, Target: node, DstID: n.ident,
		Epoch: n.epoch, Token: token, Name: name,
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

// Program returns the program of a machine's root, for assertions. nil while
// the machine is down or does not exist. Read only: calling into it outside a
// callback has no Ctx.
//
// Every invariant has to decide what a nil program means for it. "At most one
// leader" skips crashed nodes, since a dead node has no opinion. "A majority is
// reachable" counts them, since their absence is the point. There is no default
// that is right for both.
func (s *Sim) Program(id sys.Addr) sys.Program {
	if n, ok := s.machines[id]; ok {
		return n.handler
	}
	return nil
}

// Volume reads a volume directly. It includes writes that are not synced
// yet, so a crash can still lose them. nil if there is no such volume.
func (s *Sim) Volume(name string) sys.VolumeReader {
	st, ok := s.volumes[name]
	if !ok {
		return nil
	}
	return storeReader{st}
}

// Get reads a machine's volume directly. It includes writes that are not
// synced yet, so a crash can still lose them.
func (s *Sim) Get(id sys.Addr, key string) ([]byte, bool) {
	return s.node(id).storage.Get(key)
}

func (s *Sim) Keys(id sys.Addr) []string {
	return s.node(id).storage.Keys()
}

// Status reports whether a machine is healthy, crashed or paused. Up() only
// distinguishes healthy from everything else.
func (s *Sim) Status(id sys.Addr) Status {
	return s.node(id).status
}

func (s *Sim) node(id sys.Addr) *node {
	n, ok := s.machines[id]
	if !ok {
		panic(fmt.Sprintf("sim: machine %s does not exist in sim", id))
	}
	return n
}

func (s *Sim) nodeRand(id sys.Addr) Rand {
	return s.node(id).rand
}

func (s *Sim) nodeNow(id sys.Addr) Time {
	return s.node(id).clock.now(s.now)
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
	if err != nil {
		s.err = err
	}
	return true, err
}

// dispatch handles one popped event: applies an input, drops or defers it, or
// runs one turn. 3.3.
func (s *Sim) dispatch(evt Event) error {
	switch evt.Kind {
	case EvInput:
		s.emit(Record{Kind: RecInput, Name: evt.In.String()})
		s.stepErr = nil
		if err := s.guard(ErrHarnessPanic, evt, func() { evt.In.apply(s) }); err != nil {
			return err
		}
		return s.stepErr

	case EvRestart:
		n := s.machines[evt.Target]
		if n.status != Crashed || n.epoch != evt.Epoch {
			s.dropped(evt, "restart superseded")
			return nil
		}
		s.stepErr = nil
		s.reboot(n)
		return s.stepErr

	case EvResume:
		if !s.resume(s.machines[evt.Target], evt.Token) {
			s.dropped(evt, "resume superseded")
		}
		return nil
	}

	if evt.Target == sys.Outside {
		switch {
		case evt.Conn != s.network.link(evt.Source, evt.Target).epoch:
			s.dropped(evt, "connection reset")
		case !s.network.reachable(evt.Source, evt.Target):
			s.dropped(evt, "partitioned in flight")
		default:
			s.emit(Record{Kind: RecOutsideReceived, Peer: evt.SrcID, Data: evt.Data})
		}
		return nil
	}

	n := s.machines[evt.Target]

	// reasons the event won't run, the first match gives the reason. 3.3.
	switch {
	case evt.Epoch != n.epoch || n.status == Crashed:
		// Pushed for a process that is gone: the machine crashed, and maybe
		// came back as a new incarnation.
		s.dropped(evt, "process gone")
		return nil

	case evt.Kind == EvDeliver && evt.Conn != s.network.link(evt.Source, evt.Target).epoch:
		// The connection was reset while this was on the wire.
		s.dropped(evt, "connection reset")
		return nil

	case evt.Kind == EvDeliver && !s.network.reachable(evt.Source, evt.Target):
		// Partition formed while this was on the wire.
		s.dropped(evt, "partitioned in flight")
		return nil

	case evt.Kind == EvTimer && evt.Token != n.timers[evt.Name]:
		s.dropped(evt, "timer superseded")
		return nil

	case n.status == Paused:
		n.deferred = append(n.deferred, evt)
		s.emit(Record{Kind: RecDeferred, Proc: evt.DstID, Name: evt.Kind.name()})
		return nil
	}

	s.effects.reset()
	ctx := &ctx{
		sim:  s,
		self: evt.Target,
		out:  &s.effects,
		gen:  s.events,
	}

	var callback string
	switch evt.Kind {
	case EvStart:
		callback = "start"
	case EvDeliver:
		callback = "message"
	case EvTimer:
		callback = "timer:" + evt.Name
	}
	s.emit(Record{Kind: RecHandled, Proc: n.ident, Peer: evt.SrcID, Name: callback, Data: evt.Data})

	if err := s.guard(ErrProgramFault, evt, func() {
		defer func() { ctx.done = true }()
		switch evt.Kind {
		case EvStart:
			n.handler.OnStart(ctx)
		case EvDeliver:
			// a copy: the event's Data is in the records, and the program
			// may keep or change what it is given
			n.handler.OnMessage(ctx, evt.Source, bytes.Clone(evt.Data))
		case EvTimer:
			n.handler.OnTimer(ctx, evt.Name)
		default:
			panic(fmt.Sprintf("sim: unroutable event kind: %v", evt.Kind))
		}
	}); err != nil {
		return err
	}

	s.drain(evt.Target)
	if ctx.crash {
		s.crash(evt.Target, ctx.crashDowntime, "in callback")
	}
	return nil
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
		o.Observe(r)
	}
}

// endStep closes a step: the step end record, then the state digests and the
// state records. 3.3 step 6.
func (s *Sim) endStep() {
	s.emit(Record{Kind: RecStepEnd})
	s.foldState()
	s.reportStates()
}

// guard runs one call. A panic becomes a run error of the given kind, so it
// gets a seed, a plan and a trace like any other failure.
func (s *Sim) guard(kind error, evt Event, call func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(crashHere); ok {
				return // CrashMachine: the callback stops here, the run goes on
			}
			who := string(evt.Target)
			if n, ok := s.machines[evt.Target]; ok {
				who = n.ident
			}
			err = fmt.Errorf("%w at t=%d #%d on %s: %v", kind, s.now, evt.Seq, who, r)
		}
	}()
	call()
	return nil
}

// drain applies the turn's effects in the order the program emitted them.
//
// Nothing in apply may emit further effects: the loop bounds are fixed at
// entry, so an append here would be silently dropped.
func (s *Sim) drain(node sys.Addr) {
	n := len(s.effects.buf)
	for i := range s.effects.buf {
		s.apply(node, &s.effects.buf[i])
	}
	if len(s.effects.buf) != n {
		panic("sim: effects appended during drain")
	}
}

func (s *Sim) apply(node sys.Addr, ef *Effect) {
	n := s.node(node)
	switch ef.Kind {
	case EfPut:
		n.storage.Put(ef.Key, ef.Value)
		s.emit(Record{Kind: RecWrite, Proc: n.ident, Name: dataMount + "/" + ef.Key})
	case EfSync:
		n.storage.Sync()
		s.emit(Record{Kind: RecSync, Proc: n.ident, Name: dataMount})
	case EfCancelTimer:
		n.bumpTimer(ef.Name) // bumping the token invalidates the pending fire
		s.emit(Record{Kind: RecTimerCancelled, Proc: n.ident, Name: ef.Name})
	case EfSetTimer:
		// Bump first, so an earlier fire for this name goes stale. That makes
		// SetTimer reset rather than stack, which is what Raft wants from
		// every AppendEntries.
		token := n.bumpTimer(ef.Name)
		at := s.now.Add(ef.After)
		s.pushTimer(node, ef.Name, at, token)
		s.emit(Record{Kind: RecTimerSet, Proc: n.ident, Name: ef.Name, Detail: "at=" + strconv.FormatInt(int64(at), 10)})
	case EfSend:
		s.send(node, ef.To, ef.Data)
	case EfDelete:
		n.storage.Delete(ef.Key)
		s.emit(Record{Kind: RecDelete, Proc: n.ident, Name: dataMount + "/" + ef.Key})
	default:
		panic(fmt.Sprintf("sim: unknown effect kind %v", ef.Kind))
	}
}

// identOf is the identity of whoever is at address a now: a machine's root,
// or the outside.
func (s *Sim) identOf(a sys.Addr) string {
	if a == sys.Outside {
		return string(sys.Outside)
	}
	return s.machines[a].ident
}

// send takes data that is already a copy (Ctx.Send or the Send input made it),
// so it is shared by the deliveries and the records and nobody changes it.
func (s *Sim) send(from, to sys.Addr, data []byte) {
	src := s.identOf(from)

	// Resolve the address now. A message to nobody is dropped, and the
	// sender learns it only from a timeout.
	dst := string(sys.Outside)
	var epoch uint64
	if to != sys.Outside {
		n, ok := s.machines[to]
		if !ok || n.status == Crashed {
			s.emit(Record{Kind: RecSent, Proc: src, Peer: string(to), Data: data})
			s.emit(Record{Kind: RecDropped, Peer: src, Name: "deliver", Detail: "no such address"})
			return
		}
		dst, epoch = n.ident, n.epoch
	}
	s.emit(Record{Kind: RecSent, Proc: src, Peer: dst, Data: data})

	cfg := s.network.config(from, to)
	loss := s.streams.loss.Int64N(1_000_000) < int64(cfg.LossPPM)
	dup := s.streams.dup.Int64N(1_000_000) < int64(cfg.DupPPM)

	base := Event{At: s.now, Kind: EvDeliver, Source: from, Target: to, SrcID: src, DstID: dst}

	if !s.network.reachable(from, to) {
		s.dropped(base, "unreachable at send")
		return
	}
	if loss {
		s.dropped(base, "loss")
		return
	}
	base.Data, base.Epoch = data, epoch
	s.scheduleDeliver(base, cfg)
	if dup {
		s.scheduleDeliver(base, cfg)
		s.emit(Record{Kind: RecDuplicated, Proc: src, Peer: dst})
	}
}

func (s *Sim) scheduleDeliver(e Event, cfg LinkConfig) {
	l := s.network.link(e.Source, e.Target)
	at := s.now.Add(cfg.Delay.Sample(s.streams.delay))

	// In FIFO the ordering is preserved. The cursor is kept up to date while
	// reordering too, so when FIFO comes back on, new messages still go after
	// the ones in flight.
	if !cfg.Reorder {
		at = max(at, l.lastArrival+1)
	}
	l.lastArrival = max(l.lastArrival, at)

	e.At, e.Conn = at, l.epoch
	s.push(e)
}

// View gives a read-only view of a machine's root process, for StateString
// and the other optional interfaces of sys.
func (s *Sim) View(id sys.Addr) sys.View {
	return view{sim: s, self: id}
}

// foldState mixes process state into the hash, catching two runs with an
// identical record stream but divergent state. Expensive: off by default.
func (s *Sim) foldState() {
	if !s.cfg.HashState {
		return
	}
	b := s.hash.buf[:0]
	for _, id := range s.order { // boot order, not map order
		n := s.machines[id]
		if n.handler == nil {
			// Down. There is no volatile state to fold, and that absence is
			// itself part of the run: fold a marker so a down machine and a
			// live one with empty state hash differently.
			b = append(b, 0xFD)
			b = appendString(b, string(id))
			continue
		}
		d, ok := n.handler.(sys.StateDigester)
		if !ok {
			continue
		}
		b = append(b, 0xFE)
		b = appendString(b, n.ident)
		mark := len(b)
		b = binary.LittleEndian.AppendUint64(b, 0) // length, filled in below
		b = d.AppendDigest(s.View(id), b)
		binary.LittleEndian.PutUint64(b[mark:], uint64(len(b)-mark-8))
	}
	s.hash.write(b)
	s.hash.buf = b
}

// reportStates emits a state record for every live process whose state
// string changed since the last one.
func (s *Sim) reportStates() {
	if !s.cfg.StateRecs {
		return
	}
	for _, id := range s.order {
		n := s.machines[id]
		r, ok := n.handler.(sys.StateReporter)
		if !ok {
			continue // also nil: a down machine has no state
		}
		st := r.StateString(s.View(id))
		if last, seen := s.lastState[n.ident]; seen && last == st {
			continue
		}
		s.lastState[n.ident] = st
		s.emit(Record{Kind: RecState, Proc: n.ident, Detail: st})
	}
}

// States returns what every machine currently believes, for assertions and
// for printing on failure. Machines whose program is no StateReporter are
// left out.
func (s *Sim) States() map[sys.Addr]string {
	out := make(map[sys.Addr]string, len(s.order))
	for _, id := range s.order {
		h := s.machines[id].handler
		if h == nil {
			out[id] = "down"
			continue
		}
		if r, ok := h.(sys.StateReporter); ok {
			out[id] = r.StateString(s.View(id))
		}
	}
	return out
}

func (s *Sim) StatesString() string {
	var b strings.Builder
	states := s.States()
	for _, id := range s.order {
		if st, ok := states[id]; ok {
			fmt.Fprintf(&b, "  %s: %s\n", id, st)
		}
	}
	return b.String()
}
