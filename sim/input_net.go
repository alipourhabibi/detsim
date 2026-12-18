package sim

import (
	"fmt"
	"slices"

	"github.com/alipourhabibi/detsim/sys"
)

// Link sets the base config of every link from a machine matching From to a
// machine matching To. A selector is *, a machine name, @outside, or
// key=value for a label. The last matching Link wins.
type Link struct {
	From, To string
	Config   LinkConfig
}

func (l Link) String() string {
	c := l.Config
	return fmt.Sprintf("link from=%s to=%s delay=%s loss=%d dup=%d order=%s",
		l.From, l.To, c.Delay, c.LossPPM, c.DupPPM, orderText(&c.Reorder))
}

func (l Link) apply(s *Sim) {
	if err := l.Config.Delay.check(); err != nil {
		s.refuse("", "link", err.Error())
		return
	}
	s.network.bases = append(s.network.bases, l)
}

// Degrade lays changes over every link that matches the selectors. A nil
// field leaves the link as it is.
type Degrade struct {
	From, To string
	Loss     *uint32 // parts per million
	Dup      *uint32 // parts per million
	Reorder  *bool
}

func (d Degrade) String() string {
	return fmt.Sprintf("degrade from=%s to=%s loss=%s dup=%s order=%s",
		d.From, d.To, ppmText(d.Loss), ppmText(d.Dup), orderText(d.Reorder))
}

func (d Degrade) apply(s *Sim) {
	s.network.degrade(d, s.order)
}

// Partition blocks every pair between machine set A and machine set B, both
// ways.
type Partition struct{ A, B []sys.Addr }

func (p Partition) String() string {
	return "partition a=" + listText(p.A) + " b=" + listText(p.B)
}

func (p Partition) apply(s *Sim) {
	for _, m := range p.A {
		if slices.Contains(p.B, m) {
			s.refuse("", "partition", string(m)+" on both sides")
			return
		}
	}
	id := s.network.partition(p.A, p.B)
	s.emit(Record{Kind: RecNetworkChange, Name: "partition",
		Detail: fmt.Sprintf("rule=%d %s|%s", id, listText(p.A), listText(p.B))})
}

// Isolate blocks a machine from every other machine and the outside, both
// ways, including machines booted later.
type Isolate struct{ Machine sys.Addr }

func (i Isolate) String() string { return "isolate machine=" + string(i.Machine) }

func (i Isolate) apply(s *Sim) {
	if i.Machine == sys.Outside {
		s.refuse("", "isolate", "the outside is no machine")
		return
	}
	id := s.network.isolate(i.Machine)
	s.emit(Record{Kind: RecNetworkChange, Name: "isolate", Detail: fmt.Sprintf("rule=%d %s", id, i.Machine)})
}

// Block blocks one direction, from every machine in From to every machine in
// To.
type Block struct{ From, To []sys.Addr }

func (b Block) String() string {
	return "block from=" + listText(b.From) + " to=" + listText(b.To)
}

func (b Block) apply(s *Sim) {
	id := s.network.block(b.From, b.To)
	s.emit(Record{Kind: RecNetworkChange, Name: "block",
		Detail: fmt.Sprintf("rule=%d %s -> %s", id, listText(b.From), listText(b.To))})
}

// Reset drops everything in flight between two machines, both ways, as a TCP
// reset does.
type Reset struct{ A, B sys.Addr }

func (r Reset) String() string { return fmt.Sprintf("reset a=%s b=%s", r.A, r.B) }

func (r Reset) apply(s *Sim) {
	s.network.reset(r.A, r.B)
}

// Heal removes one rule, or with Rule 0 every rule and every overlay.
type Heal struct{ Rule RuleID }

func (h Heal) String() string { return fmt.Sprintf("heal rule=%d", h.Rule) }

func (h Heal) apply(s *Sim) {
	if !s.network.heal(h.Rule) {
		s.refuse("", "heal", fmt.Sprintf("no rule %d", h.Rule))
		return
	}
	s.emit(Record{Kind: RecNetworkChange, Name: "heal", Detail: fmt.Sprintf("rule=%d", h.Rule)})
}

// Quiesce makes the network perfect, for liveness checks.
type Quiesce struct{}

func (Quiesce) String() string { return "quiesce" }

func (Quiesce) apply(s *Sim) {
	s.network.quiesce(s.order)
}

// Send is a message from the outside to a process. It goes over the outside's
// link to the process's machine, like any other message.
type Send struct {
	To   sys.Addr
	Data []byte
}

func (m Send) String() string { return fmt.Sprintf("send to=%s data=%s", m.To, hexText(m.Data)) }

func (m Send) apply(s *Sim) {
	if m.To == sys.Outside {
		s.refuse("", "send", "to the outside")
		return
	}
	s.send(sys.Outside, string(sys.Outside), m.To, append([]byte(nil), m.Data...))
}
