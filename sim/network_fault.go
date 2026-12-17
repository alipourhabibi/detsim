package sim

import (
	"fmt"
	"io"
	"slices"

	"github.com/alipourhabibi/detsim/sys"
)

var (
	_ Fault = PartitionFault{}
	_ Fault = IsolateFault{}
	_ Fault = HealFault{}
	_ Fault = ResetConnectionFault{}
	_ Fault = LossLinkFault{}
	_ Fault = QuiesceFault{}
)

type PartitionFault struct {
	A []sys.Addr
	B []sys.Addr
}

func NewPartitionFault(a, b []sys.Addr) Fault {
	sa := slices.Sorted(slices.Values(a))
	sb := slices.Sorted(slices.Values(b))
	if len(sa) > 0 && len(sb) > 0 && sa[0] > sb[0] {
		sa, sb = sb, sa
	}
	return PartitionFault{A: sa, B: sb}
}

func (f PartitionFault) Apply(s *Sim) {
	id := s.network.partition(f.A, f.B)
	s.emit(Record{Kind: RecNetworkChange, Name: "partition", Detail: fmt.Sprintf("rule=%d %v|%v", id, f.A, f.B)})
}

func (f PartitionFault) HashInto(w io.Writer) {
	h := hashTag(w, 'P')
	h.nodes(f.A)
	h.nodes(f.B)
}

func (f PartitionFault) Equal(other any) bool {
	o, ok := other.(PartitionFault)
	return ok && slices.Equal(f.A, o.A) && slices.Equal(f.B, o.B)
}

func (f PartitionFault) String() string {
	return fmt.Sprintf("partition %v|%v", f.A, f.B)
}

type IsolateFault struct {
	Node sys.Addr
}

func NewIsolateFault(node sys.Addr) Fault {
	return IsolateFault{Node: node}
}

func (f IsolateFault) Apply(s *Sim) {
	id := s.network.isolate(f.Node)
	s.emit(Record{Kind: RecNetworkChange, Name: "isolate", Detail: fmt.Sprintf("rule=%d %s", id, f.Node)})
}

func (f IsolateFault) HashInto(w io.Writer) {
	h := hashTag(w, 'I')
	h.node(f.Node)
}

func (f IsolateFault) String() string {
	return fmt.Sprintf("isolate %s", f.Node)
}

func (f IsolateFault) Equal(other any) bool {
	o, ok := other.(IsolateFault)
	return ok && f.Node == o.Node
}

type HealFault struct {
	ID RuleID
}

func NewHealFault(id RuleID) Fault {
	return HealFault{
		ID: id,
	}
}

func (f HealFault) Apply(s *Sim) {
	s.network.heal(f.ID)
}

func (f HealFault) HashInto(w io.Writer) {
	h := hashTag(w, 'H')
	h.rule(f.ID)
}

func (f HealFault) Equal(other any) bool {
	o, ok := other.(HealFault)
	return ok && f == o
}

func (f HealFault) String() string {
	if f.ID == 0 {
		return "heal all"
	}
	return fmt.Sprintf("heal rule=%d", f.ID)
}

type LossLinkFault struct {
	From, To sys.Addr
	DropPPM  uint32
}

func NewDropLinkFault(from, to sys.Addr, dropPPM uint32) Fault {
	return LossLinkFault{From: from, To: to, DropPPM: dropPPM}
}

func (f LossLinkFault) Apply(s *Sim) {
	s.network.setLoss(f.From, f.To, f.DropPPM)
}

func (f LossLinkFault) HashInto(w io.Writer) {
	h := hashTag(w, 'D')
	h.node(f.From)
	h.node(f.To)
	h.u64(uint64(f.DropPPM))
}

func (f LossLinkFault) String() string {
	return fmt.Sprintf("drop %s -> %s %.4f%%", f.From, f.To, float64(f.DropPPM)/10000)
}

func (f LossLinkFault) Equal(other any) bool {
	o, ok := other.(LossLinkFault)
	return ok && f == o
}

type DuplicateLinkFault struct {
	From, To     sys.Addr
	DuplicatePPM uint32
}

func NewDuplicateLinkFault(from, to sys.Addr, duplicatePPM uint32) Fault {
	return DuplicateLinkFault{From: from, To: to, DuplicatePPM: duplicatePPM}
}

func (f DuplicateLinkFault) Apply(s *Sim) {
	s.network.setDup(f.From, f.To, f.DuplicatePPM)
}

func (f DuplicateLinkFault) HashInto(w io.Writer) {
	h := hashTag(w, 'U')
	h.node(f.From)
	h.node(f.To)
	h.u64(uint64(f.DuplicatePPM))
}

func (f DuplicateLinkFault) String() string {
	return fmt.Sprintf("duplicate %s -> %s %.4f%%", f.From, f.To, float64(f.DuplicatePPM)/10000)
}

func (f DuplicateLinkFault) Equal(other any) bool {
	o, ok := other.(DuplicateLinkFault)
	return ok && f == o
}

type ResetConnectionFault struct {
	From sys.Addr
	To   sys.Addr
}

func NewResetConnectionFault(from, to sys.Addr) Fault {
	return ResetConnectionFault{From: from, To: to}
}

func (f ResetConnectionFault) Apply(s *Sim) {
	s.network.resetConnection(f.From, f.To)
}

func (f ResetConnectionFault) HashInto(w io.Writer) {
	h := hashTag(w, 'X')
	h.node(f.From)
	h.node(f.To)
}

func (f ResetConnectionFault) String() string {
	return fmt.Sprintf("reset connection %s -> %s", f.From, f.To)
}

func (f ResetConnectionFault) Equal(other any) bool {
	o, ok := other.(ResetConnectionFault)
	return ok && f == o
}

// BlockLinkFault stops traffic one way, from -> to.
type BlockLinkFault struct{ From, To sys.Addr }

func (f BlockLinkFault) Apply(s *Sim) {
	id := s.network.blockDirection([]sys.Addr{f.From}, []sys.Addr{f.To})
	s.emit(Record{Kind: RecNetworkChange, Name: "block", Detail: fmt.Sprintf("rule=%d %s -> %s", id, f.From, f.To)})
}

func (f BlockLinkFault) HashInto(w io.Writer) {
	h := hashTag(w, 'B')
	h.node(f.From)
	h.node(f.To)
}

func (f BlockLinkFault) String() string {
	return fmt.Sprintf("block %s -> %s", f.From, f.To)
}

func (f BlockLinkFault) Equal(other any) bool {
	o, ok := other.(BlockLinkFault)
	return ok && f == o
}

// QuiesceFault makes the network perfect: no rules, no loss, no dup, FIFO.
// Only for the liveness phase. Heal(0) goes back to the config instead.
type QuiesceFault struct{}

func (QuiesceFault) Apply(s *Sim) {
	s.network.perfectify()
}

func (QuiesceFault) HashInto(w io.Writer) {
	hashTag(w, 'Q')
}

func (QuiesceFault) String() string {
	return "quiesce"
}

func (QuiesceFault) Equal(other any) bool {
	_, ok := other.(QuiesceFault)
	return ok
}
