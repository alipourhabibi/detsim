package sim

import (
	"fmt"
	"strings"
)

// Version is the engine version. Raise it whenever a change alters the hash of
// an existing run. Corpus files and exported labs store it.
const Version = 1

// Observer gets every record, in order, inline. It must not change the run or
// the record's Data.
type Observer interface {
	Observe(r Record)
}

// ObserverFunc adapts a function to an Observer.
type ObserverFunc func(Record)

func (f ObserverFunc) Observe(r Record) { f(r) }

// Record is one thing that happened. Every record goes to the observers, and
// every record except notes and state goes into the run hash.
type Record struct {
	N      uint64 // position in the stream, counting notes and state too
	At     Time
	Kind   RecordKind
	Event  uint64 // Seq of the event being handled
	Parent uint64 // Seq of the event that caused that one
	Proc   string // identity of the process this is about
	Peer   string // the other end, for sends and deliveries
	Name   string // timer name, volume key, note event, input text
	Object string // notes: the object the note is about
	Detail string // a reason, a note's detail, a state string
	Data   []byte // message body; never changed after the record is made
}

type RecordKind uint8

// Record kinds. Fixed once released: new kinds go at the end, and changing a
// value raises Version.
const (
	RecInput RecordKind = iota
	RecHandled
	RecDropped
	RecDeferred
	RecSent
	RecOutsideReceived
	RecDuplicated
	RecTimerSet
	RecTimerCancelled
	RecWrite
	RecDelete
	RecSync
	RecRollback
	RecWipe
	RecSpawned
	RecExited
	RecMachineCrash
	RecRestarted
	RecPaused
	RecResumed
	RecNetworkChange
	RecRefused
	RecBuggify
	RecNote
	RecState
	RecStepEnd
)

var recordKindNames = [...]string{
	RecInput:           "input",
	RecHandled:         "handled",
	RecDropped:         "dropped",
	RecDeferred:        "deferred",
	RecSent:            "sent",
	RecOutsideReceived: "outside received",
	RecDuplicated:      "duplicated",
	RecTimerSet:        "timer set",
	RecTimerCancelled:  "timer cancelled",
	RecWrite:           "write",
	RecDelete:          "delete",
	RecSync:            "sync",
	RecRollback:        "rollback",
	RecWipe:            "wipe",
	RecSpawned:         "spawned",
	RecExited:          "exited",
	RecMachineCrash:    "machine crash",
	RecRestarted:       "restarted",
	RecPaused:          "paused",
	RecResumed:         "resumed",
	RecNetworkChange:   "network change",
	RecRefused:         "refused",
	RecBuggify:         "buggify",
	RecNote:            "note",
	RecState:           "state",
	RecStepEnd:         "step end",
}

func (k RecordKind) String() string {
	if int(k) < len(recordKindNames) {
		return recordKindNames[k]
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// Hashed says if the kind goes into the run hash. Notes and state are left
// out, so a program can gain a Note and every saved seed still means the same
// run.
func (k RecordKind) Hashed() bool {
	return k != RecNote && k != RecState
}

// String is one line for a trace dump.
func (r Record) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "t=%-8d #%-4d %-15s", r.At, r.Event, r.Kind)
	field := func(s string) {
		if s != "" {
			b.WriteByte(' ')
			b.WriteString(s)
		}
	}
	field(r.Proc)
	switch r.Kind {
	case RecSent, RecDuplicated:
		field("-> " + r.Peer)
	case RecHandled, RecDropped:
		if r.Peer != "" {
			field("<- " + r.Peer)
		}
	default:
		field(r.Peer)
	}
	field(r.Name)
	field(r.Object)
	if r.Data != nil {
		field(FormatData(r.Data))
	}
	if r.Detail != "" {
		field("(" + r.Detail + ")")
	}
	return b.String()
}
