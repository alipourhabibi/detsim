package sim

import (
	"fmt"

	"github.com/alipourhabibi/detsim/sys"
)

type EffectKind uint8

const (
	EfPut EffectKind = iota
	EfSync
	EfCancelTimer
	EfSetTimer
	EfSend
	EfDelete
	EfSpawn
	EfKill
	EfCreateVolume
	EfDeleteVolume
)

func (k EffectKind) String() string {
	switch k {
	case EfPut:
		return "put"
	case EfSync:
		return "sync"
	case EfCancelTimer:
		return "cancelTimer"
	case EfSetTimer:
		return "setTimer"
	case EfSend:
		return "send"
	case EfDelete:
		return "delete"
	case EfSpawn:
		return "spawn"
	case EfKill:
		return "kill"
	case EfCreateVolume:
		return "createVolume"
	case EfDeleteVolume:
		return "deleteVolume"
	}
	return fmt.Sprintf("EfUnknown(%d)", uint8(k))
}

func (e Effect) String() string {
	switch e.Kind {
	case EfPut:
		return fmt.Sprintf("put %q (%d bytes)", e.Key, len(e.Value))
	case EfSync:
		return "sync"
	case EfCancelTimer:
		return fmt.Sprintf("cancelTimer %q", e.Name)
	case EfSetTimer:
		return fmt.Sprintf("setTimer %q after=%d", e.Name, e.After)
	case EfSend:
		return fmt.Sprintf("send ->%s %s", e.To, FormatData(e.Data))
	case EfDelete:
		return fmt.Sprintf("delete %q", e.Key)
	default:
		return fmt.Sprintf("%v", e.Kind)
	}
}

type Effect struct {
	Kind  EffectKind
	To    sys.Addr      // EfSend, EfKill; EfSpawn: the child's address
	Spec  sys.SpawnSpec // EfSpawn
	Data  []byte        // EfSend: the body, already copied
	Name  string
	After Duration
	Key   string
	Value []byte
}

// Effects is the buffer Ctx writes into. One per Sim, reused across events.
type Effects struct {
	buf []Effect
}

func (e *Effects) reset() {
	clear(e.buf) // GC
	e.buf = e.buf[:0]
}
