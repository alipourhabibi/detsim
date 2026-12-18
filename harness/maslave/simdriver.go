package maslave

import (
	"encoding/binary"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/protocol/maslave"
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
		panic("maslave: " + string(a) + " is no maslave node")
	}
	return n
}

// tickPeriod is in milliseconds, the protocol's unit.
const (
	tickPeriod = 100
)

type Driver struct {
	node *maslave.Node
	turn *sys.Turn
}

func (d *Driver) AppendDigest(_ sys.View, b []byte) []byte {
	b = append(b, 'm')
	b = binary.LittleEndian.AppendUint64(b, d.node.Round)
	b = binary.LittleEndian.AppendUint64(b, d.node.PingsSent)
	b = binary.LittleEndian.AppendUint64(b, d.node.PingsReceived)
	return binary.LittleEndian.AppendUint64(b, d.node.PongsReceived)
}

func (d *Driver) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (d *Driver) OnStart(ctx sys.Ctx) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()
	d.node.Start()
}

func (d *Driver) OnTimer(ctx sys.Ctx, name string) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()
	d.node.OnTick(name)
}

func (d *Driver) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()
	msg, err := maslave.Decode(data)
	if err != nil {
		panic(err)
	}
	d.node.OnMessage(id(from), msg)
}

func (d *Driver) Node() *maslave.Node {
	return d.node
}

type transport struct {
	turn *sys.Turn
}

func (t transport) Send(to int, msg any) {
	t.turn.Ctx().Send(Addr(to), maslave.Encode(msg))
}

type clock struct {
	turn *sys.Turn
}

// Now is in milliseconds, the protocol's unit.
func (c clock) Now() int64 { return int64(c.turn.Ctx().Now()) / int64(sim.Millisecond) }

func (c clock) SetTimer(name string, after int64) {
	c.turn.Ctx().SetTimer(name, sim.Duration(after)*sim.Millisecond)
}

// Node returns the protocol state of node id. Call it again after a restart,
// the old one is gone.
func Node(s *sim.Sim, id int) *maslave.Node {
	return s.Program(Addr(id)).(*Driver).node
}

// NewMasterSlavePinger builds a sim with one master pinging the slaves over
// links with config net, and submits the setup.
func NewMasterSlavePinger(config sim.Config, net sim.LinkConfig, masterNode int, slaveNodes []int) *sim.Sim {
	build := func(self int, peers []int, role maslave.Role) sys.Program {
		tn := &sys.Turn{}
		return &Driver{
			turn: tn,
			node: maslave.New(self, peers, role, tickPeriod, transport{tn}, clock{tn}),
		}
	}
	config.Loader = sim.Programs{
		"master": func(args []byte) sys.Program { return build(masterNode, slaveNodes, maslave.Master) },
		"slave": func(args []byte) sys.Program {
			self, err := strconv.Atoi(string(args))
			if err != nil {
				panic("maslave: bad slave args " + string(args))
			}
			return build(self, nil, maslave.Slave)
		},
	}
	s := sim.New(config)
	s.Submit(0, sim.Link{From: "*", To: "*", Config: net})
	s.Submit(0, sim.Boot{Name: Addr(masterNode), Image: "master"})
	for _, id := range slaveNodes {
		s.Submit(0, sim.Boot{Name: Addr(id), Image: "slave", Args: []byte(strconv.Itoa(id))})
	}
	return s
}
