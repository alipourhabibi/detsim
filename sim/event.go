package sim

import (
	"fmt"

	"github.com/alipourhabibi/detsim/sys"
)

// Time and Duration are sys's, here so the kernel's own code reads short.
type (
	Time     = sys.Time
	Duration = sys.Duration
)

const (
	Microsecond = sys.Microsecond
	Millisecond = sys.Millisecond
	Second      = sys.Second
)

type EventKind uint8

const (
	EvDeliver   EventKind = iota // a message arrives
	EvTimer                      // a timer fires
	EvRestart                    // a crashed machine comes back up, after its downtime
	EvInput                      // an input changes the world
	EvStart                      // a process gets OnStart
	EvResume                     // a paused machine resumes, after its pause
	EvChildExit                  // a parent learns that a child died
)

type Event struct {
	At     Time
	Seq    uint64 // assigned by Sim at insertion; makes ordering total
	Kind   EventKind
	Pid    uint64   // the target process; 0 for inputs and machine events
	Target sys.Addr // the target's address, or the machine for machine events
	Source sys.Addr // sender; empty for timers
	DstID  string   // the target's identity when this was pushed, for records
	SrcID  string   // EvDeliver only: the sender's identity when it sent
	Parent uint64   // Seq of the event that caused this one; 0 if root

	Epoch uint64 // EvRestart only: the machine's down token when it crashed
	Conn  uint64 // EvDeliver only: link epoch at send time; stale => discard
	Token uint64 // EvTimer only: the timer's token at schedule time
	Name  string // EvTimer only: timer name

	// Requeued is set on events that waited while the node was paused.
	// They run before other events at the same time, so a message that
	// lands exactly at resume time can't pass older ones on the same link.
	Requeued bool

	Data []byte   // EvDeliver only: the message body, a copy made at send
	In   Input    // EvInput only
	Exit sys.Exit // EvChildExit only; Name is the child's address
}

// name is the event kind as records show it.
func (k EventKind) name() string {
	switch k {
	case EvDeliver:
		return "deliver"
	case EvTimer:
		return "timer"
	case EvRestart:
		return "restart"
	case EvInput:
		return "input"
	case EvStart:
		return "start"
	case EvResume:
		return "resume"
	case EvChildExit:
		return "child-exit"
	}
	return k.String()
}

func (k EventKind) String() string {
	switch k {
	case EvDeliver:
		return "EventDeliver"
	case EvTimer:
		return "EventTimer"
	case EvRestart:
		return "EventRestart"
	case EvInput:
		return "EventInput"
	case EvStart:
		return "EventStart"
	case EvResume:
		return "EventResume"
	case EvChildExit:
		return "EventChildExit"
	}
	return fmt.Sprintf("EvUnknown(%d)", uint8(k))
}

// Describe formats the event without the time and seq prefix
func (e Event) Describe() string {
	switch e.Kind {
	case EvDeliver:
		return fmt.Sprintf("deliver %s->%s ep=%d %s", e.Source, e.Target, e.Epoch, FormatData(e.Data))
	case EvTimer:
		return fmt.Sprintf("timer %q tok=%d", e.Name, e.Token)
	case EvRestart:
		return fmt.Sprintf("restart ep=%d", e.Epoch)
	case EvInput:
		return fmt.Sprintf("input %v", e.In)
	default:
		return e.Kind.String()
	}
}

func (e Event) String() string {
	return fmt.Sprintf("t=%d #%d %s", e.At, e.Seq, e.Describe())
}

// FormatData prints a message body for a trace: as text when every byte is
// printable ASCII, so a protocol with a text format reads well, else as hex.
func FormatData(b []byte) string {
	for _, c := range b {
		if c < 0x20 || c > 0x7e {
			return fmt.Sprintf("0x%x", b)
		}
	}
	return string(b)
}
