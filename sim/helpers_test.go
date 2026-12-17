package sim

import (
	"bytes"
	"encoding/binary"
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

func noop(int) Handler { return NoOpHandler{} }

// stable returns a factory that hands back the SAME handler instance for a
// given id on every build, including across restarts.
//
// Deliberately unrealistic: a real node gets fresh volatile state on restart,
// which is the whole point of the durable/volatile split. Reusing the instance
// is how a test observes what happened across a restart boundary, so these
// handlers must only accumulate observations, never protocol state.
func stable[T Handler](made map[int]T, mk func(id int) T) NodeFactory {
	return func(id int) Handler {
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
	onRestart func(*Ctx)
	onTimer   func(*Ctx, string)
	onMessage func(*Ctx, int, []byte)
}

func (h effectHandler) OnRestart(c *Ctx) {
	if h.onRestart != nil {
		h.onRestart(c)
	}
}

func (h effectHandler) OnTimer(c *Ctx, name string) {
	if h.onTimer != nil {
		h.onTimer(c, name)
	}
}

func (h effectHandler) OnMessage(c *Ctx, from int, m []byte) {
	if h.onMessage != nil {
		h.onMessage(c, from, m)
	}
}
