package pingpong

import (
	"encoding/binary"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/protocol/pingpong"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// Addr is the machine of protocol node id. The protocol counts nodes, the
// kernel names them.
func Addr(id int) sys.Addr {
	return sys.Addr("n" + strconv.Itoa(id))
}

// id reads back what Addr wrote.
func id(a sys.Addr) int {
	n, err := strconv.Atoi(strings.TrimPrefix(string(a), "n"))
	if err != nil {
		panic("pingpong: " + string(a) + " is no pingpong node")
	}
	return n
}

// Interval is the tick period in milliseconds.
const (
	Interval = 50
)

type transport struct {
	turn *sys.Turn // shared with driver turn
}

func (t *transport) Send(to int, msg pingpong.Ball) {
	t.turn.Ctx().Send(Addr(to), pingpong.Encode(msg))
}

type driver struct {
	node *pingpong.PingPong
	turn *sys.Turn
}

func (d *driver) AppendDigest(_ sys.View, b []byte) []byte {
	b = append(b, 'p')
	b = binary.LittleEndian.AppendUint64(b, d.node.Rounds) // Count is config, Rounds is state
	return binary.LittleEndian.AppendUint64(b, d.node.Ticks)
}

func (d *driver) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (d *driver) OnStart(ctx sys.Ctx) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()
	ctx.SetTimer("tick", sim.Duration(d.node.Interval)*sim.Millisecond)
	d.node.Start()
}

func (d *driver) OnTimer(ctx sys.Ctx, name string) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()
	if d.node.OnTick() {
		ctx.SetTimer(name, sim.Duration(d.node.Interval)*sim.Millisecond)
	}
}

func (d *driver) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	ballMsg, err := pingpong.Decode(data)
	if err != nil {
		panic(err)
	}

	if ballMsg.IsPing {
		d.node.PingDeliver(id(from), ballMsg)
	} else {
		d.node.PongDeliver(id(from), ballMsg)
	}
}

// Node returns the protocol state of node id. Call it again after a restart,
// the old one is gone.
func Node(s *sim.Sim, id int) *pingpong.PingPong {
	return s.Program(Addr(id)).(*driver).node
}

// NewPingPong builds the sim but does not start it, so the caller can add
// invariants or use StartWith first.
func NewPingPong(config sim.Config, a, b int, rounds uint64) *sim.Sim {
	newNode := func(peer int, rounds uint64, starter bool) sim.NodeFactory {
		return func(a sys.Addr) sys.Program {
			tn := &sys.Turn{}
			return &driver{
				node: pingpong.New(id(a), peer, rounds, 2*rounds, &transport{tn}, starter, Interval),
				turn: tn,
			}
		}
	}

	return sim.New(config, []sys.Addr{Addr(a), Addr(b)}, nil,
		sim.WithFactory(Addr(a), newNode(b, rounds, true)),
		sim.WithFactory(Addr(b), newNode(a, rounds, false)),
	)
}
