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
	ErrMaxEvents    = errors.New("reached max events")
	ErrHandlerPanic = errors.New("handler panic")
	ErrFaultPanic   = errors.New("fault panic")
)

type Config struct {
	Seed      uint64
	MaxEvents uint64 // hard cap; guards runaway zero-delay loops

	// Observers get every record, in order. The run hash is computed
	// whatever they are, so attaching one never changes a run.
	Observers []Observer

	// HashState folds every StateDigester into the hash after each step.
	HashState bool

	// StateRecs emits a state record when a StateReporter's string changes.
	StateRecs bool

	NetworkConfig NetworkConfig
	NewStore      func(id sys.Addr) Store

	// MaxClockSkew sets how far a node clock can be from sim time. Each node
	// gets a fixed offset in [-MaxClockSkew, MaxClockSkew). 0 means no skew.
	MaxClockSkew Duration
}

func (c Config) String() string {
	return fmt.Sprintf("sim maxevents=%d hashstate=%t staterecs=%t skew=%d %s",
		c.MaxEvents, c.HashState, c.StateRecs, c.MaxClockSkew, c.NetworkConfig)
}

type Sim struct {
	now     Time
	cfg     Config
	seq     uint64
	current uint64 // Seq of the event being executed, for Parent linking
	parent  uint64 // Parent of the event being executed, for records
	events  uint64
	started bool
	bootErr error // error from Start, every run method returns it

	queue   eventQueue
	streams *streams

	network *Network
	effects Effects

	nodes map[sys.Addr]*node
	index map[sys.Addr]nodeIdx // machine -> dense index, for the link matrix
	order []sys.Addr           // machines in boot order

	invariants []Invariant

	observers []Observer
	hash      runHash
	records   uint64            // records emitted, for Record.N
	lastState map[string]string // last state record per identity, for StateRecs

	buggifyOn    map[string]bool // points on for this run, set by Plan.Apply
	buggifySeen  map[string]int  // times the code reached this point
	buggifyFired map[string]int  // visits that took the bad path
}

type Option func(*Sim)

// overrides the default factory for one node.
func WithFactory(id sys.Addr, f NodeFactory) Option {
	return func(s *Sim) {
		if f == nil {
			panic(fmt.Sprintf("sim: WithFactory(%s): nil factory", id))
		}
		s.node(id).factory = f
	}
}

// Create a simulator with default network and nodes config
// New makes a simulator with one machine per name in nodes, in that order.
// Each machine runs one program, its root process, with the machine's name as
// its address.
func New(cfg Config, nodes []sys.Addr, factory NodeFactory, opts ...Option) *Sim {

	if len(nodes) == 0 {
		panic("sim: no nodes")
	}

	if cfg.MaxClockSkew < 0 {
		panic(fmt.Sprintf("sim: MaxClockSkew must be >= 0, got %d", cfg.MaxClockSkew))
	}

	order := slices.Clone(nodes)

	newStore := cfg.NewStore
	if newStore == nil {
		newStore = func(sys.Addr) Store {
			return NewMemStore()
		}
	}

	index := make(map[sys.Addr]nodeIdx, len(order))
	nodeMap := make(map[sys.Addr]*node, len(order))

	for i, id := range order {

		if err := checkSegment(string(id)); err != nil {
			panic(fmt.Sprintf("sim: machine name: %v", err))
		}

		if _, dup := index[id]; dup {
			panic(fmt.Sprintf("sim: duplicate machine %s", id))
		}

		st := newStore(id)
		if st == nil {
			panic(fmt.Sprintf("sim: NewStore returned nil for machine %s", id))
		}

		index[id] = nodeIdx(i)
		nodeMap[id] = newNode(id, factory, st)
	}

	s := &Sim{
		cfg:     cfg,
		streams: newStreams(cfg.Seed),
		network: newNetwork(cfg.NetworkConfig, order, index),
		nodes:   nodeMap,
		order:   order,
		index:   index,

		observers: slices.Clone(cfg.Observers),
		hash:      newRunHash(),
		lastState: map[string]string{},

		buggifyOn:    map[string]bool{},
		buggifySeen:  map[string]int{},
		buggifyFired: map[string]int{},
	}

	for _, id := range order {
		n := nodeMap[id]
		n.rand = &procStream{r: s.streams.proc(n.ident)}
	}

	if cfg.MaxClockSkew > 0 {
		// Own stream, so turning skew on does not move any other draw.
		r := NewStream(cfg.Seed, StreamClock)
		for _, id := range order {
			nodeMap[id].clock.offset = Duration(r.Int64N(2*int64(cfg.MaxClockSkew)) - int64(cfg.MaxClockSkew))
		}
	}

	for _, o := range opts {
		o(s)
	}

	for _, id := range s.order {
		if s.node(id).factory == nil {
			panic(fmt.Sprintf("sim: machine %s has no factory: pass one to New or use WithFactory", id))
		}
	}

	return s

}

// Start builds every program in boot order, then calls OnStart on each so
// they can arm their initial timers.
//
// First boot and restart are the same situation: durable state exists, volatile
// state doesn't. One callback covers both, which keeps the restart path from
// being the undertested one.
func (s *Sim) Start() {
	if s.started {
		panic("sim: Start called twice")
	}
	s.started = true

	// Start has no error return, so a panic here is saved in bootErr and
	// returned by the first run call.
	for _, id := range s.order {
		n := s.node(id)
		boot := Event{Kind: EvRestart, Target: id}
		if s.bootErr = s.guard(ErrHandlerPanic, boot, n.build); s.bootErr != nil {
			return
		}
	}
	for _, id := range s.order {
		n := s.node(id)
		s.effects.reset()
		ctx := &ctx{sim: s, self: id, out: &s.effects, gen: s.events}
		boot := Event{Kind: EvRestart, Target: id}
		s.bootErr = s.guard(ErrHandlerPanic, boot, func() {
			defer func() { ctx.done = true }()
			n.handler.OnStart(ctx)
		})
		if s.bootErr != nil {
			return
		}
		s.drain(id)
		if ctx.crash {
			s.crashNode(id, false, ctx.crashDowntime, "in OnStart")
		}
	}

	// the first OnStart calls can already break something, check it here
	// and not blame it on the first event
	s.endStep()
	s.bootErr = s.runInvariants()
}

func (s *Sim) ScheduleFault(at Time, f Fault) uint64 {
	return s.push(Event{At: at, Kind: EvFault, Fault: f})
}

func (s *Sim) InjectFault(f Fault) uint64 {
	return s.ScheduleFault(s.now, f)
}

func (s *Sim) pushDeliver(from, to sys.Addr, at Time, data []byte) uint64 {
	return s.push(Event{
		At: at, Kind: EvDeliver, Source: from, Target: to,
		SrcID: s.node(from).ident, DstID: s.node(to).ident,
		Epoch: s.node(to).epoch,
		Conn:  s.network.link(from, to).epoch,
		Data:  data,
	})
}

func (s *Sim) pushTimer(node sys.Addr, name string, at Time, token uint64) uint64 {
	return s.push(Event{
		At: at, Kind: EvTimer, Target: node, DstID: s.node(node).ident,
		Epoch: s.node(node).epoch, Token: token, Name: name,
	})
}

func (s *Sim) pushRestart(node sys.Addr, at Time) uint64 {
	return s.push(Event{
		At: at, Kind: EvRestart, Target: node, DstID: s.node(node).ident,
		Epoch: s.node(node).epoch,
	})
}

// Run modes.
func (s *Sim) RunUntil(t Time) error {
	if s.bootErr != nil {
		return s.bootErr
	}
	for {
		next, ok := s.queue.Peek()
		if !ok || next.At > t {
			s.now = max(s.now, t) // time passed even though nothing happened; never back
			return nil
		}

		_, err := s.run()
		if err != nil {
			return err
		}
	}
}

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
	return nil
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

// RunHealed is the liveness harness: clear every fault, bring everyone up, run
// for a bounded stretch. Liveness has no instant to point at, so it is a run
// mode rather than a predicate.
func (s *Sim) RunHealed(budget Duration) error {
	// Drop faults still planned for later, or a crash planned past the last
	// RunUntil would fire in the middle of the healed phase.
	kept := s.queue[:0]
	for _, e := range s.queue {
		if e.Kind == EvFault {
			s.emit(Record{Kind: RecDropped, Name: "input", Detail: "cancelled by RunHealed",
				Event: e.Seq, Parent: e.Parent})
			continue
		}
		kept = append(kept, e)
	}
	clear(s.queue[len(kept):])
	s.queue = kept
	heap.Init(&s.queue)

	// Scheduled, not applied: repairs belong in the trace and the hash like any
	// other fault.
	s.ScheduleFault(s.now, QuiesceFault{}) // no rules, no loss, no dup, FIFO

	for _, id := range s.order {
		switch s.node(id).status {
		case Crashed:
			s.ScheduleFault(s.now, NewRestartFault(id))
		case Paused:
			s.ScheduleFault(s.now, NewResumeFault(id))
		}
	}

	return s.RunUntil(s.now.Add(budget))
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

func (s *Sim) Nodes() []sys.Addr {
	return slices.Clone(s.order) // s.order is shared with the network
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
// the machine is down. Read only: calling into it outside a callback has no
// Ctx.
//
// Every invariant has to decide what a nil program means for it. "At most one
// leader" skips crashed nodes, since a dead node has no opinion. "A majority is
// reachable" counts them, since their absence is the point. There is no default
// that is right for both.
func (s *Sim) Program(id sys.Addr) sys.Program {
	return s.node(id).handler
}

// Get reads a node's store directly, bypassing the handler. It includes
// writes that are not synced yet, so a crash can still lose them.
func (s *Sim) Get(id sys.Addr, key string) ([]byte, bool) {
	return s.node(id).storage.Get(key)
}

func (s *Sim) Keys(id sys.Addr) []string {
	return s.node(id).storage.Keys()
}

// Status reports whether a node is healthy, crashed or paused. Up() only
// distinguishes healthy from everything else.
func (s *Sim) Status(id sys.Addr) Status {
	return s.node(id).status
}

func (s *Sim) node(id sys.Addr) *node {
	n, ok := s.nodes[id]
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
// Parent; everything kind-specific is stamped by the typed helpers below,
// because the stamping rules differ per kind and a generic entry point either
// forgets them or grows a switch that reimplements the helpers anyway.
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

// run - runs one step
// return false if does nothing
func (s *Sim) run() (bool, error) {
	if s.bootErr != nil {
		return false, s.bootErr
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
	defer func() {
		s.current, s.parent = 0, 0
	}()

	if err := s.dispatch(evt); err != nil {
		return true, err
	}
	s.endStep()
	if err := s.runInvariants(); err != nil {
		return true, err
	}
	return true, nil
}

// dispatch handles one popped event: applies an input, drops or defers it, or
// runs one turn.
func (s *Sim) dispatch(evt Event) error {
	// Harness level, never reaches a program
	if evt.Kind == EvFault {
		s.emit(Record{Kind: RecInput, Name: evt.Fault.String()})
		return s.guard(ErrFaultPanic, evt, func() { evt.Fault.Apply(s) })
	}

	n := s.node(evt.Target)

	// reasons event won't run
	switch {
	case evt.Epoch != n.epoch:
		// Scheduled for a node generation that no longer exists.
		s.dropped(evt, "stale epoch")
		return nil

	case evt.Kind == EvDeliver && evt.Conn != s.network.link(evt.Source, evt.Target).epoch:
		// The connection was reset while this was on the wire.
		s.dropped(evt, "connection reset")
		return nil

	case evt.Kind == EvTimer && evt.Token != n.timers[evt.Name]:
		s.dropped(evt, "timer superseded")
		return nil

	case evt.Kind == EvDeliver && !s.network.reachable(evt.Source, evt.Target, s.now):
		// Partition formed while this was on the wire.
		s.dropped(evt, "partitioned in flight")
		return nil

	case n.status == Crashed && evt.Kind != EvRestart:
		s.dropped(evt, "node down")
		return nil

	case n.status == Paused:
		n.deferred = append(n.deferred, evt)
		s.emit(Record{Kind: RecDeferred, Proc: evt.DstID, Name: evt.Kind.name()})
		return nil
	}

	// reboot before the handled record, so a restart that can't happen is
	// only recorded as dropped and not also as run
	if evt.Kind == EvRestart && !n.reboot() {
		s.dropped(evt, "restart of a node that is not crashed")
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
	case EvRestart:
		n.rand.r = s.streams.proc(n.ident) // reboot raised the incarnation
		s.emit(Record{Kind: RecRestarted, Proc: n.ident, Name: string(n.id)})
		if err := s.guard(ErrHandlerPanic, evt, n.build); err != nil {
			return err
		}
		callback = "start"
	case EvDeliver:
		callback = "message"
	case EvTimer:
		callback = "timer:" + evt.Name
	}
	s.emit(Record{Kind: RecHandled, Proc: n.ident, Peer: evt.SrcID, Name: callback, Data: evt.Data})

	if err := s.guard(ErrHandlerPanic, evt, func() {
		defer func() { ctx.done = true }()
		switch evt.Kind {
		case EvRestart:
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
		s.crashNode(evt.Target, false, ctx.crashDowntime, "in callback")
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

// guard runs one handler call. A panic in protocol code becomes a run error,
// so it gets a seed, a plan and a trace like any other failure.
func (s *Sim) guard(kind error, evt Event, call func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(crashHere); ok {
				return // Ctx.Crash: the callback stops here, the run goes on
			}
			err = fmt.Errorf("%w at t=%d #%d on %s: %v",
				kind, s.now, evt.Seq, evt.Target, r)
		}
	}()
	call()
	return nil
}

// drain applies the turn's effects in the order the handler emitted them.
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

// send takes data that is already a copy (Ctx.Send made it), so it is shared
// by the deliveries and the trace and nobody changes it.
func (s *Sim) send(from, to sys.Addr, data []byte) {
	if from == to {
		panic("sim: can not send to itself")
	}

	src, dst := s.node(from).ident, s.node(to).ident
	s.emit(Record{Kind: RecSent, Proc: src, Peer: dst, Data: data})

	l := s.network.link(from, to)

	loss := s.streams.loss.Int64N(1_000_000) < int64(l.lossPPM)
	dup := s.streams.dup.Int64N(1_000_000) < int64(l.dupPPM)

	base := Event{At: s.now, Kind: EvDeliver, Source: from, Target: to, SrcID: src, DstID: dst}

	if !s.network.reachable(from, to, s.now) {
		s.dropped(base, "unreachable at send")
		return
	}

	if loss {
		s.dropped(base, "loss")
		return
	}
	s.scheduleDeliver(from, to, data)
	if dup {
		s.scheduleDeliver(from, to, data)
		s.emit(Record{Kind: RecDuplicated, Proc: src, Peer: dst})
	}

}

func (s *Sim) scheduleDeliver(from, to sys.Addr, data []byte) {
	link := s.network.link(from, to)
	at := s.now.Add(link.delay.Sample(s.streams.delay))

	// In FIFO the ordering is preserved. The cursor is kept up to date while
	// reordering too, so when FIFO comes back on, new messages still go after
	// the ones in flight.
	if !link.reordering {
		at = max(at, link.lastArrival+1)
	}
	link.lastArrival = max(link.lastArrival, at)

	s.pushDeliver(from, to, at, data) // stamps dest epoch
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
		n := s.node(id)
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
		n := s.node(id)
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

// States returns what every node currently believes, for assertions and for
// printing on failure. Nodes that do not implement StateReporter are omitted.
func (s *Sim) States() map[sys.Addr]string {
	out := make(map[sys.Addr]string, len(s.order))
	for _, id := range s.order {
		h := s.node(id).handler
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
