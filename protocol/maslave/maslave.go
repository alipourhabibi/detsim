package maslave

import (
	"fmt"
	"strconv"
	"strings"
)

const TickTimer = "tick"

// consumed
type Transport interface {
	Send(to int, msg any)
}

type Clock interface {
	Now() int64
	SetTimer(name string, after int64)
}

type Role uint8

const (
	Master Role = iota
	Slave
)

type Ping struct {
	Round uint64
}

type Pong struct {
	Round uint64
}

// Encode gives a Ping or Pong's wire form: "ping 3" or "pong 3".
func Encode(msg any) []byte {
	switch m := msg.(type) {
	case Ping:
		return strconv.AppendUint([]byte("ping "), m.Round, 10)
	case Pong:
		return strconv.AppendUint([]byte("pong "), m.Round, 10)
	}
	panic(fmt.Sprintf("maslave: cannot encode %T", msg))
}

// Decode reads what Encode wrote.
func Decode(data []byte) (any, error) {
	kind, round, _ := strings.Cut(string(data), " ")
	n, err := strconv.ParseUint(round, 10, 64)
	if err == nil {
		switch kind {
		case "ping":
			return Ping{Round: n}, nil
		case "pong":
			return Pong{Round: n}, nil
		}
	}
	return nil, fmt.Errorf("maslave: bad message %q", data)
}

type Node struct {
	ID    int
	Peers []int
	Role  Role

	PingsSent     uint64
	PingsReceived uint64
	PongsReceived uint64
	Round         uint64

	transport  Transport
	clock      Clock
	tickPeriod int64
}

func New(
	id int,
	peers []int,
	role Role,
	tickPeriod int64,
	transport Transport,
	clock Clock,
) *Node {
	return &Node{
		ID:         id,
		Peers:      peers,
		Role:       role,
		transport:  transport,
		clock:      clock,
		tickPeriod: tickPeriod,
	}
}

func (n *Node) OnMessage(from int, msg any) {
	switch m := msg.(type) {
	case Ping:
		n.PingsReceived++
		n.transport.Send(from, Pong{Round: m.Round})
	case Pong:
		n.PongsReceived++
	}
}

func (n *Node) OnTick(name string) {
	n.Round++
	for _, p := range n.Peers {
		n.PingsSent++
		n.transport.Send(p, Ping{
			Round: n.Round,
		})
	}
	n.clock.SetTimer(name, n.tickPeriod)
}

// Start arms the first tick. Only the master ticks; slaves are purely
// reactive, so arming a timer for them would be a timer that never matters.
func (n *Node) Start() {
	if n.Role == Master {
		n.clock.SetTimer(TickTimer, n.tickPeriod)
	}
}
