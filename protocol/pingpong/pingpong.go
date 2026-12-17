package pingpong

import (
	"fmt"
	"strconv"
	"strings"
)

type Transport interface {
	Send(to int, msg Ball)
}

type Ball struct {
	Round  uint64
	IsPing bool
}

// Encode gives a ball's wire form: "ping 3" or "pong 3".
func Encode(b Ball) []byte {
	kind := "pong"
	if b.IsPing {
		kind = "ping"
	}
	return strconv.AppendUint([]byte(kind+" "), b.Round, 10)
}

// Decode reads what Encode wrote.
func Decode(data []byte) (Ball, error) {
	kind, round, _ := strings.Cut(string(data), " ")
	n, err := strconv.ParseUint(round, 10, 64)
	if err != nil || (kind != "ping" && kind != "pong") {
		return Ball{}, fmt.Errorf("pingpong: bad ball %q", data)
	}
	return Ball{Round: n, IsPing: kind == "ping"}, nil
}

type PingPong struct {
	Id       int
	Peer     int
	Count    uint64
	Rounds   uint64
	Ticks    uint64
	MaxTicks uint64

	transport Transport

	serves bool

	Interval uint64
}

func New(
	id int,
	peer int,
	count uint64,
	maxTicks uint64,
	transport Transport,
	serves bool,
	interval uint64,
) *PingPong {
	return &PingPong{
		Id:        id,
		Peer:      peer,
		Count:     count,
		MaxTicks:  maxTicks,
		transport: transport,
		serves:    serves,
		Interval:  interval,
	}
}

func (p *PingPong) OnTick() bool {
	if p.MaxTicks <= p.Ticks {
		return false
	}
	p.Ticks++
	p.transport.Send(p.Peer, Ball{Round: p.Rounds, IsPing: true})
	return true
}

func (p *PingPong) PingDeliver(from int, msg Ball) {
	if p.Rounds >= p.Count {
		return
	}
	p.Rounds++
	p.transport.Send(from, Ball{Round: p.Rounds, IsPing: false})
}

func (p *PingPong) PongDeliver(from int, msg Ball) {

}

// in the protocol
func (p *PingPong) Start() {
	if p.serves {
		p.transport.Send(p.Peer, Ball{Round: 0, IsPing: true})
	}
}
