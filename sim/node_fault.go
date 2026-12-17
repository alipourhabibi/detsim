package sim

import (
	"fmt"
	"io"

	"github.com/alipourhabibi/detsim/sys"
)

var (
	_ Fault = CrashFault{}
	_ Fault = PauseFault{}
	_ Fault = RestartFault{}
	_ Fault = ResumeFault{}
)

type CrashFault struct {
	Node     sys.Addr
	WipeDisk bool
	Downtime Duration
}
type PauseFault struct {
	Node     sys.Addr
	Duration Duration
}

type RestartFault struct {
	Node sys.Addr
}

type ResumeFault struct {
	Node  sys.Addr
	Token uint64
}

func NewCrashFault(nodeId sys.Addr, wipeDisk bool, downtime Duration) Fault {
	return CrashFault{
		Node:     nodeId,
		WipeDisk: wipeDisk,
		Downtime: downtime,
	}
}

func (f CrashFault) HashInto(w io.Writer) {
	h := hashTag(w, 'C')
	h.node(f.Node)
	h.bool(f.WipeDisk)
	h.dur(f.Downtime)
}

func (f CrashFault) Equal(other any) bool {
	o, ok := other.(CrashFault)
	return ok && f == o
}

// node_fault.go
func (f CrashFault) Apply(s *Sim) {
	s.crashNode(f.Node, f.WipeDisk, f.Downtime, "")
}

// crashNode is a crash fault and Ctx.Crash both. why goes in the trace.
func (s *Sim) crashNode(id sys.Addr, wipe bool, downtime Duration, why string) {
	res := s.node(id).crash(wipe)
	if !res.Crashed {
		s.emit(Record{Kind: RecRefused, Proc: s.node(id).ident, Name: "crash", Detail: "already down"})
		return
	}

	n := s.node(id)
	s.emit(Record{Kind: RecMachineCrash, Proc: n.ident, Name: string(id), Detail: why})
	if res.Wiped {
		s.emit(Record{Kind: RecWipe, Proc: n.ident, Name: dataMount})
	} else if res.Lost > 0 {
		s.emit(Record{Kind: RecRollback, Proc: n.ident, Name: dataMount, Detail: fmt.Sprintf("%d keys lost", res.Lost)})
	}

	if downtime > 0 {
		s.pushRestart(id, s.now.Add(downtime))
	}
}

func (c CrashFault) String() string {
	return fmt.Sprintf("node %s crashed; wipe disk: %t; downtime: %d", c.Node, c.WipeDisk, c.Downtime)
}

func NewPauseFault(nodeId sys.Addr, duration Duration) Fault {
	return PauseFault{
		Node:     nodeId,
		Duration: duration,
	}
}

func (f PauseFault) HashInto(w io.Writer) {
	h := hashTag(w, 'Z')
	h.node(f.Node)
	h.dur(f.Duration)
}

func (f PauseFault) Equal(other any) bool {
	o, ok := other.(PauseFault)
	return ok && f == o
}

func (c PauseFault) Apply(s *Sim) {
	if c.Duration <= 0 {
		panic(fmt.Sprintf("sim: pause duration must be positive, got %d", c.Duration))
	}
	tok, ok := s.node(c.Node).pause(s.now.Add(c.Duration))
	if !ok {
		s.emit(Record{Kind: RecRefused, Proc: s.node(c.Node).ident, Name: "pause", Detail: "not up"})
		return
	}
	s.emit(Record{Kind: RecPaused, Name: string(c.Node)})
	s.ScheduleFault(s.now.Add(c.Duration), ResumeFault{Node: c.Node, Token: tok})
}

func (c PauseFault) String() string {
	return fmt.Sprintf("node %s paused; duration: %d", c.Node, c.Duration)
}

func NewRestartFault(nodeId sys.Addr) Fault {
	return RestartFault{
		Node: nodeId,
	}
}

func (f RestartFault) HashInto(w io.Writer) {
	h := hashTag(w, 'R')
	h.node(f.Node)
}

func (f RestartFault) Equal(other any) bool {
	o, ok := other.(RestartFault)
	return ok && f == o
}

func (c RestartFault) Apply(s *Sim) {
	s.pushRestart(c.Node, s.now)
}

func (c RestartFault) String() string {
	return fmt.Sprintf("node %s restarted", c.Node)
}

func NewResumeFault(nodeId sys.Addr) Fault {
	return ResumeFault{
		Node: nodeId,
	}
}

func (f ResumeFault) HashInto(w io.Writer) {
	h := hashTag(w, 'M')
	h.node(f.Node)
	h.u64(f.Token)
}

func (f ResumeFault) Equal(other any) bool {
	o, ok := other.(ResumeFault)
	return ok && f == o
}

func (c ResumeFault) Apply(s *Sim) {
	events, ok := s.node(c.Node).resume(c.Token)
	if !ok {
		s.emit(Record{Kind: RecDropped, Name: "resume", Detail: "resume superseded"})
		return
	}
	s.emit(Record{Kind: RecResumed, Name: string(c.Node)})
	for _, e := range events {
		s.requeue(e)
	}
}

func (c ResumeFault) String() string {
	return fmt.Sprintf("node %s resumed with token %d", c.Node, c.Token)
}
