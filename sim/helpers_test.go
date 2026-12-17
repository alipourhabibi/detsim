package sim

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"github.com/alipourhabibi/detsim/sys"
	"slices"
	"testing"
)

// msg is a test message: n as 8 bytes little-endian.
func msg(n int64) []byte {
	return binary.LittleEndian.AppendUint64(nil, uint64(n))
}

// msgN reads back what msg wrote.
func msgN(b []byte) int64 {
	return int64(binary.LittleEndian.Uint64(b))
}

func testConfig(seed uint64) Config {
	return Config{
		Seed:       seed,
		MaxEvents:  100_000,
		TraceLevel: TraceHashEvents,
		TraceKeep:  KeepAll,
	}
}

func noop(sys.Addr) sys.Program { return noopProgram{} }

// stable returns a factory that hands back the SAME handler instance for a
// given id on every build, including across restarts.
//
// Deliberately unrealistic: a real node gets fresh volatile state on restart,
// which is the whole point of the durable/volatile split. Reusing the instance
// is how a test observes what happened across a restart boundary, so these
// handlers must only accumulate observations, never protocol state.
func stable[T sys.Program](made map[sys.Addr]T, mk func(id sys.Addr) T) NodeFactory {
	return func(id sys.Addr) sys.Program {
		h, ok := made[id]
		if !ok {
			h = mk(id)
			made[id] = h
		}
		return h
	}
}

func hashOf(h Hashable) string {
	var b bytes.Buffer
	h.HashInto(&b)
	return b.String()
}

func droppedFor(s *Sim, reason string) int {
	return len(s.Trace().Filter(func(e Entry) bool {
		return e.Kind == EnDropped && e.Reason == reason
	}))
}

func delayedConfig(seed uint64, d Duration) Config {
	cfg := testConfig(seed)
	cfg.NetworkConfig = NetworkConfig{
		Delay: DelaySpec{Kind: DelayConstant, Base: d},
	}
	return cfg
}

func wantPanic(t *testing.T, what string) func() {
	t.Helper()
	return func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", what)
		}
	}
}

// effectHandler runs whatever you give it. For tests about what a callback
// emits, where the protocol does not matter.
type effectHandler struct {
	onRestart func(sys.Ctx)
	onTimer   func(sys.Ctx, string)
	onMessage func(sys.Ctx, sys.Addr, []byte)
}

func (h effectHandler) OnStart(c sys.Ctx) {
	if h.onRestart != nil {
		h.onRestart(c)
	}
}

func (h effectHandler) OnTimer(c sys.Ctx, name string) {
	if h.onTimer != nil {
		h.onTimer(c, name)
	}
}

func (h effectHandler) OnMessage(c sys.Ctx, from sys.Addr, m []byte) {
	if h.onMessage != nil {
		h.onMessage(c, from, m)
	}
}

func (effectHandler) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

// n is the address of the machine that was node i before the new design.
func n(i int) sys.Addr {
	return sys.Addr(fmt.Sprintf("n%d", i))
}

// ids gives the addresses n(i) for each i.
func ids(is ...int) []sys.Addr {
	out := make([]sys.Addr, len(is))
	for k, i := range is {
		out[k] = n(i)
	}
	return out
}

// noopProgram does nothing.
type noopProgram struct{}

func (noopProgram) OnStart(sys.Ctx)                         {}
func (noopProgram) OnMessage(sys.Ctx, sys.Addr, []byte)     {}
func (noopProgram) OnTimer(sys.Ctx, string)                 {}
func (noopProgram) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

// other is the peer of id in a two-machine run of n(0) and n(1).
func other(id sys.Addr) sys.Addr {
	if id == n(0) {
		return n(1)
	}
	return n(0)
}

// next is the machine after id in testNodes, wrapping around.
func next(id sys.Addr) sys.Addr {
	return testNodes[(slices.Index(testNodes, id)+1)%len(testNodes)]
}
