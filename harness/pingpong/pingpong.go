package pingpong

import (
	"encoding/binary"
	"fmt"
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

// NewPingPong builds a sim with machines a and b playing ping-pong over
// links with config net, and submits the setup. a serves.
func NewPingPong(config sim.Config, net sim.LinkConfig, a, b int, rounds uint64) *sim.Sim {
	config.Loader = sim.Programs{"pingpong": func(args []byte) sys.Program {
		var self, peer int
		var serves bool
		if _, err := fmt.Sscanf(string(args), "%d %d %t", &self, &peer, &serves); err != nil {
			panic(fmt.Sprintf("pingpong: bad args %q: %v", args, err))
		}
		tn := &sys.Turn{}
		return &driver{
			node: pingpong.New(self, peer, rounds, 2*rounds, &transport{tn}, serves, Interval),
			turn: tn,
		}
	}}
	s := sim.New(config)
	s.Submit(0, sim.Link{From: "*", To: "*", Config: net})
	s.Submit(0, sim.Boot{Name: Addr(a), Image: "pingpong", Args: fmt.Appendf(nil, "%d %d true", a, b)})
	s.Submit(0, sim.Boot{Name: Addr(b), Image: "pingpong", Args: fmt.Appendf(nil, "%d %d false", b, a)})
	return s
}
