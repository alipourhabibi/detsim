package sim

import (
	"fmt"
	"io"

	"github.com/alipourhabibi/detsim/sys"
)

var (
	_ Fault = crashFault{}
	_ Fault = pauseFault{}
	_ Fault = restartFault{}
	_ Fault = resumeFault{}
)

type crashFault struct {
	Node     sys.Addr
	WipeDisk bool
	Downtime Duration
}
type pauseFault struct {
	Node     sys.Addr
	Duration Duration
}

type restartFault struct {
	Node sys.Addr
}

type resumeFault struct {
	Node  sys.Addr
	Token uint64
}

func NewCrashFault(nodeId sys.Addr, wipeDisk bool, downtime Duration) Fault {
	return crashFault{
		Node:     nodeId,
		WipeDisk: wipeDisk,
		Downtime: downtime,
	}
}

func (f crashFault) HashInto(w io.Writer) {
	h := hashTag(w, 'C')
	h.node(f.Node)
	h.bool(f.WipeDisk)
	h.dur(f.Downtime)
}

func (f crashFault) Equal(other any) bool {
	o, ok := other.(crashFault)
	return ok && f == o
}

// node_fault.go
func (f crashFault) Apply(s *Sim) {
	s.crashNode(f.Node, f.WipeDisk, f.Downtime, "")
}

// crashNode is a crash fault and Ctx.Crash both. why goes in the trace.
func (s *Sim) crashNode(id sys.Addr, wipe bool, downtime Duration, why string) {
	res := s.node(id).crash(wipe)
	if !res.Crashed {
		s.trace.Note(EnNote, s.now, id, "crash ignored: already down", s.current)
		return
	}

	s.trace.Note(EnCrash, s.now, id, why, s.current)
	s.history.abandonClient(id, s.now)
	if res.Wiped {
		s.trace.Note(EnDiskWiped, s.now, id, "", s.current)
	} else if res.Lost > 0 {
		s.trace.Note(EnRollback, s.now, id, fmt.Sprintf("%d unsynced keys lost", res.Lost), s.current)
	}

	if downtime > 0 {
		s.pushRestart(id, s.now.Add(downtime))
	}
}

func (c crashFault) String() string {
	return fmt.Sprintf("node %s crashed; wipe disk: %t; downtime: %d", c.Node, c.WipeDisk, c.Downtime)
}

func NewPauseFault(nodeId sys.Addr, duration Duration) Fault {
	return pauseFault{
		Node:     nodeId,
		Duration: duration,
	}
}

func (f pauseFault) HashInto(w io.Writer) {
	h := hashTag(w, 'Z')
	h.node(f.Node)
	h.dur(f.Duration)
}

func (f pauseFault) Equal(other any) bool {
	o, ok := other.(pauseFault)
	return ok && f == o
}

func (c pauseFault) Apply(s *Sim) {
	if c.Duration <= 0 {
		panic(fmt.Sprintf("sim: pause duration must be positive, got %d", c.Duration))
	}
	tok, ok := s.node(c.Node).pause(s.now.Add(c.Duration))
	if !ok {
		s.trace.Note(EnNote, s.now, c.Node, "pause ignored: node not healthy", s.current)
		return
	}
	s.trace.Note(EnPause, s.now, c.Node, "", s.current)
	s.ScheduleFault(s.now.Add(c.Duration), resumeFault{Node: c.Node, Token: tok})
}

func (c pauseFault) String() string {
	return fmt.Sprintf("node %s paused; duration: %d", c.Node, c.Duration)
}

func NewRestartFault(nodeId sys.Addr) Fault {
	return restartFault{
		Node: nodeId,
	}
}

func (f restartFault) HashInto(w io.Writer) {
	h := hashTag(w, 'R')
	h.node(f.Node)
}

func (f restartFault) Equal(other any) bool {
	o, ok := other.(restartFault)
	return ok && f == o
}

func (c restartFault) Apply(s *Sim) {
	s.pushRestart(c.Node, s.now)
}

func (c restartFault) String() string {
	return fmt.Sprintf("node %s restarted", c.Node)
}

func NewResumeFault(nodeId sys.Addr) Fault {
	return resumeFault{
		Node: nodeId,
	}
}

func (f resumeFault) HashInto(w io.Writer) {
	h := hashTag(w, 'M')
	h.node(f.Node)
	h.u64(f.Token)
}

func (f resumeFault) Equal(other any) bool {
	o, ok := other.(resumeFault)
	return ok && f == o
}

func (c resumeFault) Apply(s *Sim) {
	events, ok := s.node(c.Node).resume(c.Token)
	if !ok {
		s.trace.Dropped(Event{At: s.now, Kind: EvFault, Target: c.Node},
			"resume superseded")
		return
	}
	s.trace.Note(EnResume, s.now, c.Node, "", s.current)
	for _, e := range events {
		s.requeue(e)
	}
}

func (c resumeFault) String() string {
	return fmt.Sprintf("node %s resumed with token %d", c.Node, c.Token)
}
