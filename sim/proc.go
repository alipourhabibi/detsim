package sim

import (
	"bytes"
	"fmt"
	"maps"
	"strings"

	"github.com/alipourhabibi/detsim/sys"
)

// FaultPolicy says what a program fault means.
type FaultPolicy uint8

const (
	// FailRun stops the run with ErrProgramFault. The failure has a seed and
	// can shrink. For bug hunting.
	FailRun FaultPolicy = iota

	// KillProcess ends the process and its subtree with reason Faulted, and
	// the run goes on. For the lab.
	KillProcess
)

// proc is one running instance of a program. Its pid never repeats in a run,
// so an event for a dead pid is dropped even when the address came back.
type proc struct {
	pid      uint64
	addr     sys.Addr // server-1/docker#1, the same after a machine restart
	ident    string   // server-1@2/docker#1, for records and the random stream
	m        *machine
	parent   *proc   // nil for a machine's root
	children []*proc // live children, in spawn order
	image    string
	prog     sys.Program
	rand     Rand
	timers   map[string]uint64 // name to current token.
	spawns   map[string]int    // spawn count per name.
	flows    map[uint64]*flow  // flows to other processes by pid; 0 is the outside
	mounts   map[string]*volume
	dead     bool
}

// newProc checks the mounts, loads a program, gives it a pid, attaches the
// mounts and pushes its start event. If a check or the load fails it returns
// nil and the reason, and nothing is created.
func (s *Sim) newProc(m *machine, parent *proc, addr sys.Addr, ident, image string, args []byte, mounts map[string]string) (*proc, string) {
	if why := s.checkMounts(mounts); why != "" {
		return nil, why
	}
	var (
		prog sys.Program
		err  error
	)
	call := func() { prog, err = s.loader.Load(image, args) }
	if perr := s.guard(ErrProgramFault, ident, call); perr != nil {
		// a panic in Load is a program fault.
		if s.cfg.OnFault == FailRun {
			s.stepErr = perr
			return nil, ""
		}
		return nil, perr.Error()
	}
	if err == nil && prog == nil {
		s.stepErr = fmt.Errorf("%w: Load(%q) gave no program and no error", ErrHarnessPanic, image)
		return nil, ""
	}
	if err != nil {
		return nil, err.Error()
	}
	s.nextPid++
	p := &proc{
		pid:    s.nextPid,
		addr:   addr,
		ident:  ident,
		m:      m,
		parent: parent,
		image:  image,
		prog:   prog,
		rand:   s.streams.proc(ident), // one stream per pid
		timers: map[string]uint64{},
		spawns: map[string]int{},
		flows:  map[uint64]*flow{},
	}
	if parent != nil {
		parent.children = append(parent.children, p)
	}
	s.attach(p, mounts)
	s.procs[p.pid] = p
	s.byAddr[addr] = p
	s.plist = append(s.plist, p)
	// pushed before anything else can target the new pid, so OnStart is the
	// first callback.
	s.push(Event{At: s.now, Kind: EvStart, Pid: p.pid, Target: addr, DstID: ident})
	return p, ""
}

// spawn applies a Spawn effect of p.
func (s *Sim) spawn(p *proc, ef *Effect) {
	suffix := strings.TrimPrefix(string(ef.To), string(p.addr))
	child, why := s.newProc(p.m, p, ef.To, p.ident+suffix, ef.Spec.Image, ef.Spec.Args, ef.Spec.Mounts)
	if child == nil {
		if why == "" {
			return // a fault or a harness bug: stepErr has it
		}
		s.refuse(p.ident, "spawn "+string(ef.To), why)
		s.tell(p, ef.To, sys.Exit{Reason: sys.StartFailed, Code: -1, Detail: why})
		return
	}
	s.emit(Record{Kind: RecSpawned, Proc: child.ident, Peer: p.ident, Name: ef.Spec.Image})
}

// tell pushes a child-exit event to parent at the current time.
func (s *Sim) tell(parent *proc, child sys.Addr, exit sys.Exit) {
	s.push(Event{At: s.now, Kind: EvChildExit, Pid: parent.pid, Target: parent.addr, DstID: parent.ident,
		Name: string(child), Exit: exit})
}

// kill ends top and its subtree, children before their parent and siblings
// in pid order, one exited record each. why is the reason in the records. If
// tell, top's parent gets a child-exit with exit.
//
// A root that dies takes its machine down with it; the caller says what
// happens to its writes.
func (s *Sim) kill(top *proc, why string, exit sys.Exit, tell bool) {
	var die func(q *proc)
	die = func(q *proc) {
		for _, c := range q.children {
			die(c)
		}
		q.children = nil
		q.dead = true
		s.detach(q)
		delete(s.procs, q.pid)
		delete(s.byAddr, q.addr)
		detail := fmt.Sprintf("code=%d", exit.Code)
		if exit.Detail != "" {
			detail += " " + exit.Detail
		}
		s.emit(Record{Kind: RecExited, Proc: q.ident, Name: why, Detail: detail})
	}
	die(top)

	if parent := top.parent; parent != nil {
		for i, c := range parent.children {
			if c == top {
				parent.children = append(parent.children[:i], parent.children[i+1:]...)
				break
			}
		}
		if tell {
			s.tell(parent, top.addr, exit)
		}
	}
}

// end ends top for a reason that is not a crash. A root takes its machine down
// with it, and nobody is told. lose rolls back the machine's unsynced writes,
// as for a root fault.
func (s *Sim) end(top *proc, why string, exit sys.Exit, lose bool) {
	if top.parent != nil {
		s.kill(top, why, exit, true)
		return
	}
	m := top.m
	s.kill(top, why, exit, false)
	m.root = nil
	s.down(m, why)
	if lose {
		s.rollback(m.name)
	}
}

// turn runs one callback of p: the program, then its effects in order, then
// an Exit or CrashMachine.
func (s *Sim) turn(p *proc, evt Event) error {
	s.effects.reset()
	c := &ctx{sim: s, p: p, out: &s.effects, gen: s.events}

	var callback string
	switch evt.Kind {
	case EvStart:
		callback = "start"
	case EvDeliver:
		callback = "message"
	case EvTimer:
		callback = "timer:" + evt.Name
	case EvChildExit:
		callback = "child-exit"
	}
	r := Record{Kind: RecHandled, Proc: p.ident, Peer: evt.SrcID, Name: callback, Data: evt.Data}
	if evt.Kind == EvChildExit {
		r.Object = evt.Name
		r.Detail = fmt.Sprintf("%s code=%d %s", evt.Exit.Reason, evt.Exit.Code, evt.Exit.Detail)
	}
	s.emit(r)

	owner, fault := s.call(p, func() {
		defer func() { c.done = true }()
		switch evt.Kind {
		case EvStart:
			p.prog.OnStart(c)
		case EvDeliver:
			// a copy: the event's Data is in the records, and the program
			// may keep or change what it is given
			p.prog.OnMessage(c, evt.Source, bytes.Clone(evt.Data))
		case EvTimer:
			p.prog.OnTimer(c, evt.Name)
		case EvChildExit:
			p.prog.OnChildExit(c, sys.Addr(evt.Name), evt.Exit)
		default:
			panic(fmt.Sprintf("sim: unroutable event kind: %v", evt.Kind))
		}
	})
	if fault != nil {
		return s.fault(owner, fault)
	}

	s.drain(p)
	switch {
	case c.exit:
		s.end(p, "exited", sys.Exit{Reason: sys.Exited, Code: c.exitCode}, false)
	case c.crash:
		s.crash(p.m.name, c.crashDowntime, "in callback")
	}
	return nil
}

// call runs one callback of p. A panic in it is a program fault: it returns
// the process it belongs to and the error. A stale Ctx is its owner's fault,
// whoever called it.
func (s *Sim) call(p *proc, f func()) (owner *proc, err error) {
	defer func() {
		r := recover()
		switch r := r.(type) {
		case nil, crashHere, exitHere:
			return // CrashMachine and Exit: the callback stops here
		case staleCtx:
			if q := s.procs[r.pid]; q != nil {
				p = q
			}
		}
		owner = p
		err = fmt.Errorf("%w at t=%d #%d on %s: %v", ErrProgramFault, s.now, s.current, p.ident, r)
	}()
	f()
	return nil, nil
}

// fault applies the fault policy to a program fault of p. Under KillProcess
// the turn's effects are thrown away: half a turn is a state the program
// never chose.
func (s *Sim) fault(p *proc, err error) error {
	if s.cfg.OnFault == FailRun {
		return err
	}
	text := strings.TrimPrefix(err.Error(), ErrProgramFault.Error()+" ")
	s.end(p, "faulted", sys.Exit{Reason: sys.Faulted, Code: -1, Detail: text}, true)
	return nil
}

// killEffect applies a Kill of p's descendant. A descendant that already died
// is refused: it may have just exited.
func (s *Sim) killEffect(p *proc, target sys.Addr) {
	q := s.byAddr[target]
	if q == nil {
		s.refuse(p.ident, "kill "+string(target), "no such process")
		return
	}
	s.kill(q, "killed", sys.Exit{Reason: sys.Killed, Code: -1, Detail: "by " + p.ident}, true)
}

// Kill ends a process and its subtree from outside. Its parent is told; a
// root takes its machine down with writes kept.
type Kill struct{ Addr sys.Addr }

func (k Kill) String() string { return "kill addr=" + string(k.Addr) }

func (k Kill) apply(s *Sim) {
	q := s.byAddr[k.Addr]
	if q == nil {
		s.refuse("", "kill "+string(k.Addr), "no such process")
		return
	}
	s.end(q, "killed", sys.Exit{Reason: sys.Killed, Code: -1, Detail: "by input"}, false)
}

// mountsOf copies a mount map, so the caller can't change it later.
func mountsOf(m map[string]string) map[string]string {
	return maps.Clone(m)
}
