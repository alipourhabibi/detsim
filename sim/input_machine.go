package sim

import (
	"fmt"
	"maps"

	"github.com/alipourhabibi/detsim/sys"
)

// Boot creates a machine. Its root process runs Image, loaded with Args, and
// gets OnStart at the current time. Labels and skew are fixed for the
// machine's life, and every restart runs the same image again.
//
// Mounts are kept, but until named volumes arrive a machine has one volume,
// named after it and mounted as "data".
type Boot struct {
	Name   sys.Addr
	Image  string
	Args   []byte
	Mounts map[string]string // mount name to volume name
	Labels map[string]string // such as dc=A, for Link selectors
	Skew   Duration          // this machine's clock minus sim time
}

func (b Boot) String() string {
	return fmt.Sprintf("boot name=%s image=%s args=%s mounts=%s labels=%s skew=%d",
		b.Name, b.Image, hexText(b.Args), kvText(b.Mounts), kvText(b.Labels), b.Skew)
}

func (b Boot) apply(s *Sim) {
	if err := checkSegment(string(b.Name)); err != nil {
		s.refuse("", "boot", err.Error())
		return
	}
	if _, ok := s.machines[b.Name]; ok {
		s.refuse("", "boot", "machine exists")
		return
	}
	if err := checkLabels(b.Labels); err != nil {
		s.refuse("", "boot", err.Error())
		return
	}
	b.Args = append([]byte(nil), b.Args...)
	b.Mounts, b.Labels = maps.Clone(b.Mounts), maps.Clone(b.Labels)
	n := newNode(b, s.volume(string(b.Name)))
	n.rand = &procStream{r: s.streams.proc(n.ident)}
	s.machines[b.Name] = n
	s.order = append(s.order, b.Name)
	s.start(n)
}

// Crash is power loss: every process of the machine dies, its unsynced writes
// are lost, and nobody is told. With Downtime > 0 it restarts after that
// long; 0 keeps it down until a Restart.
type Crash struct {
	Machine  sys.Addr
	Downtime Duration
}

func (c Crash) String() string {
	return fmt.Sprintf("crash machine=%s downtime=%d", c.Machine, c.Downtime)
}

func (c Crash) apply(s *Sim) {
	if c.Downtime < 0 {
		s.refuse("", "crash", fmt.Sprintf("negative downtime %d", c.Downtime))
		return
	}
	if s.machine(c.Machine, "crash") == nil {
		return
	}
	s.crash(c.Machine, c.Downtime, "")
}

// Restart brings a down machine back: a new incarnation, a fresh program, and
// OnStart.
type Restart struct{ Machine sys.Addr }

func (r Restart) String() string { return "restart machine=" + string(r.Machine) }

func (r Restart) apply(s *Sim) {
	n := s.machine(r.Machine, "restart")
	if n == nil {
		return
	}
	if n.status != Crashed {
		s.refuse(n.ident, "restart", "not down")
		return
	}
	s.reboot(n)
}

// Pause freezes a machine that is up. Its events wait and run in order on
// Resume. With Duration > 0 it resumes by itself after that long.
type Pause struct {
	Machine  sys.Addr
	Duration Duration
}

func (p Pause) String() string {
	return fmt.Sprintf("pause machine=%s duration=%d", p.Machine, p.Duration)
}

func (p Pause) apply(s *Sim) {
	if p.Duration < 0 {
		s.refuse("", "pause", fmt.Sprintf("negative duration %d", p.Duration))
		return
	}
	n := s.machine(p.Machine, "pause")
	if n == nil {
		return
	}
	tok, ok := n.pause()
	if !ok {
		s.refuse(n.ident, "pause", "not up")
		return
	}
	s.emit(Record{Kind: RecPaused, Name: string(p.Machine)})
	if p.Duration > 0 {
		s.push(Event{At: s.now.Add(p.Duration), Kind: EvResume, Target: p.Machine,
			DstID: n.ident, Token: tok})
	}
}

// Resume unfreezes a paused machine.
type Resume struct{ Machine sys.Addr }

func (r Resume) String() string { return "resume machine=" + string(r.Machine) }

func (r Resume) apply(s *Sim) {
	n := s.machine(r.Machine, "resume")
	if n == nil {
		return
	}
	if !s.resume(n, 0) {
		s.refuse(n.ident, "resume", "not paused")
	}
}
