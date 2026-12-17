package sim

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

// msg is a test message: n as 8 bytes little-endian.
func msg(n int64) []byte {
	return binary.LittleEndian.AppendUint64(nil, uint64(n))
}

// msgN reads back what msg wrote.
func msgN(b []byte) int64 {
	return int64(binary.LittleEndian.Uint64(b))
}

// tcfg is a Config plus the network every link of a test run gets. A nil
// net is a perfect network with no delay, which most tests want.
type tcfg struct {
	Config
	net *LinkConfig
}

func testConfig(seed uint64) tcfg {
	return tcfg{Config: Config{
		Seed:      seed,
		MaxEvents: 100_000,
		Observers: []Observer{&recorder{}},
	}}
}

// NodeFactory builds a machine's program from its name, as tests did before
// the Loader.
type NodeFactory func(id sys.Addr) sys.Program

// factoryLoader loads image m with the factory for machine m.
type factoryLoader struct {
	def NodeFactory
	per map[sys.Addr]NodeFactory
}

func (l factoryLoader) Load(image string, _ []byte) (sys.Program, error) {
	m := sys.Addr(image)
	if f, ok := l.per[m]; ok {
		return f(m), nil
	}
	if l.def == nil {
		return nil, fmt.Errorf("no such image: %s", image)
	}
	return l.def(m), nil
}

type testOpt func(*factoryLoader)

// withFactory gives machine id its own factory.
func withFactory(id sys.Addr, f NodeFactory) testOpt {
	return func(l *factoryLoader) { l.per[id] = f }
}

// newSim builds a Sim with one link config for every link and a machine per
// name, all booted at time 0 with the machine's name as their image.
func newSim(cfg tcfg, machines []sys.Addr, f NodeFactory, opts ...testOpt) *Sim {
	l := factoryLoader{def: f, per: map[sys.Addr]NodeFactory{}}
	for _, o := range opts {
		o(&l)
	}
	cfg.Loader = l
	s := New(cfg.Config)
	net := LinkConfig{}
	if cfg.net != nil {
		net = *cfg.net
	}
	s.Submit(0, Link{From: "*", To: "*", Config: net})
	for _, m := range machines {
		bootWithVolume(s, m, string(m))
	}
	return s
}

// start runs the setup inputs and every OnStart at time 0, as Start did. An
// error stays in the Sim, so the next run call returns it.
func start(s *Sim) {
	for {
		e, ok := s.queue.Peek()
		if !ok || e.At != 0 || (e.Kind != EvInput && e.Kind != EvStart) {
			return
		}
		if _, err := s.run(); err != nil {
			return
		}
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

func droppedFor(s *Sim, reason string) int {
	return len(recs(s).filter(func(r Record) bool {
		return r.Kind == RecDropped && r.Detail == reason
	}))
}

func delayedConfig(seed uint64, d Duration) tcfg {
	cfg := testConfig(seed)
	cfg.net = &LinkConfig{Delay: DelaySpec{Kind: DelayConstant, Base: d}}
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

// recorder keeps every record. sim can't import trace in its own tests.
type recorder struct{ all []Record }

func (r *recorder) Observe(x Record) { r.all = append(r.all, x) }

func (r *recorder) filter(pred func(Record) bool) []Record {
	var out []Record
	for _, x := range r.all {
		if pred(x) {
			out = append(out, x)
		}
	}
	return out
}

// recs is the recorder testConfig attached to s.
func recs(s *Sim) *recorder {
	for _, o := range s.observers {
		if r, ok := o.(*recorder); ok {
			return r
		}
	}
	panic("sim test: no recorder; build the Config with testConfig")
}

// isDelivery is the handled record of a message.
func isDelivery(r Record) bool {
	return r.Kind == RecHandled && r.Name == "message"
}

// bootWithVolume boots machine m running image, with a volume named like the
// machine mounted as "data", as machines had before volumes were named.
func bootWithVolume(s *Sim, m sys.Addr, image string) {
	s.Submit(0, VolumeCreate{Name: string(m)})
	s.Submit(0, Boot{Name: m, Image: image, Mounts: map[string]string{"data": string(m)}})
}
