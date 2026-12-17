package hunt

import (
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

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

func testConfig(seed uint64) sim.Config {
	return sim.Config{Seed: seed, MaxEvents: 100_000}
}

func noop(sys.Addr) sys.Program { return noopProgram{} }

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

// pingOnTimer sends its peer a message every 10 and counts what it gets.
type pingOnTimer struct {
	noopProgram
	peer     sys.Addr
	received int
}

func (p *pingOnTimer) AppendDigest(_ sys.View, b []byte) []byte {
	b = append(b, 'P')
	return binary.LittleEndian.AppendUint64(b, uint64(p.received))
}

func (p *pingOnTimer) OnStart(ctx sys.Ctx) { ctx.SetTimer("t", 10) }

func (p *pingOnTimer) OnTimer(ctx sys.Ctx, name string) {
	ctx.Send(p.peer, []byte("ping"))
	ctx.SetTimer(name, 10)
}

func (p *pingOnTimer) OnMessage(sys.Ctx, sys.Addr, []byte) { p.received++ }
