package sim

import (
	"fmt"
	"io"
	"slices"

	"github.com/alipourhabibi/detsim/sys"
)

var (
	_ Fault = partitionFault{}
	_ Fault = isolateFault{}
	_ Fault = healFault{}
	_ Fault = resetConnectionFault{}
	_ Fault = lossLinkFault{}
	_ Fault = quiesceFault{}
)

type partitionFault struct {
	A []sys.Addr
	B []sys.Addr
}

func NewPartitionFault(a, b []sys.Addr) Fault {
	sa := slices.Sorted(slices.Values(a))
	sb := slices.Sorted(slices.Values(b))
	if len(sa) > 0 && len(sb) > 0 && sa[0] > sb[0] {
		sa, sb = sb, sa
	}
	return partitionFault{A: sa, B: sb}
}

func (f partitionFault) Apply(s *Sim) {
	id := s.network.partition(f.A, f.B)
	s.trace.Note(EnPartition, s.now, "",
		fmt.Sprintf("partition %v|%v rule=%d", f.A, f.B, id), s.current)
}

func (f partitionFault) HashInto(w io.Writer) {
	h := hashTag(w, 'P')
	h.nodes(f.A)
	h.nodes(f.B)
}

func (f partitionFault) Equal(other any) bool {
	o, ok := other.(partitionFault)
	return ok && slices.Equal(f.A, o.A) && slices.Equal(f.B, o.B)
}

func (f partitionFault) String() string {
	return fmt.Sprintf("partition %v|%v", f.A, f.B)
}

type isolateFault struct {
	Node sys.Addr
}

func NewIsolateFault(node sys.Addr) Fault {
	return isolateFault{Node: node}
}

func (f isolateFault) Apply(s *Sim) {
	id := s.network.isolate(f.Node)
	s.trace.Note(EnPartition, s.now, f.Node,
		fmt.Sprintf("isolate %s rule=%d", f.Node, id), s.current)
}

func (f isolateFault) HashInto(w io.Writer) {
	h := hashTag(w, 'I')
	h.node(f.Node)
}

func (f isolateFault) String() string {
	return fmt.Sprintf("isolate %s", f.Node)
}

func (f isolateFault) Equal(other any) bool {
	o, ok := other.(isolateFault)
	return ok && f.Node == o.Node
}

type healFault struct {
	ID RuleID
}

func NewHealFault(id RuleID) Fault {
	return healFault{
		ID: id,
	}
}

func (f healFault) Apply(s *Sim) {
	s.network.heal(f.ID)
}

func (f healFault) HashInto(w io.Writer) {
	h := hashTag(w, 'H')
	h.rule(f.ID)
}

func (f healFault) Equal(other any) bool {
	o, ok := other.(healFault)
	return ok && f == o
}

func (f healFault) String() string {
	if f.ID == 0 {
		return "heal all"
	}
	return fmt.Sprintf("heal rule=%d", f.ID)
}

type lossLinkFault struct {
	From, To sys.Addr
	DropPPM  uint32
}

func NewDropLinkFault(from, to sys.Addr, dropPPM uint32) Fault {
	return lossLinkFault{From: from, To: to, DropPPM: dropPPM}
}

func (f lossLinkFault) Apply(s *Sim) {
	s.network.setLoss(f.From, f.To, f.DropPPM)
}

func (f lossLinkFault) HashInto(w io.Writer) {
	h := hashTag(w, 'D')
	h.node(f.From)
	h.node(f.To)
	h.u64(uint64(f.DropPPM))
}

func (f lossLinkFault) String() string {
	return fmt.Sprintf("drop %s -> %s %.4f%%", f.From, f.To, float64(f.DropPPM)/10000)
}

func (f lossLinkFault) Equal(other any) bool {
	o, ok := other.(lossLinkFault)
	return ok && f == o
}

type duplicateLinkFault struct {
	From, To     sys.Addr
	DuplicatePPM uint32
}

func NewDuplicateLinkFault(from, to sys.Addr, duplicatePPM uint32) Fault {
	return duplicateLinkFault{From: from, To: to, DuplicatePPM: duplicatePPM}
}

func (f duplicateLinkFault) Apply(s *Sim) {
	s.network.setDup(f.From, f.To, f.DuplicatePPM)
}

func (f duplicateLinkFault) HashInto(w io.Writer) {
	h := hashTag(w, 'U')
	h.node(f.From)
	h.node(f.To)
	h.u64(uint64(f.DuplicatePPM))
}

func (f duplicateLinkFault) String() string {
	return fmt.Sprintf("duplicate %s -> %s %.4f%%", f.From, f.To, float64(f.DuplicatePPM)/10000)
}

func (f duplicateLinkFault) Equal(other any) bool {
	o, ok := other.(duplicateLinkFault)
	return ok && f == o
}

type resetConnectionFault struct {
	From sys.Addr
	To   sys.Addr
}

func NewResetConnectionFault(from, to sys.Addr) Fault {
	return resetConnectionFault{From: from, To: to}
}

func (f resetConnectionFault) Apply(s *Sim) {
	s.network.resetConnection(f.From, f.To)
}

func (f resetConnectionFault) HashInto(w io.Writer) {
	h := hashTag(w, 'X')
	h.node(f.From)
	h.node(f.To)
}

func (f resetConnectionFault) String() string {
	return fmt.Sprintf("reset connection %s -> %s", f.From, f.To)
}

func (f resetConnectionFault) Equal(other any) bool {
	o, ok := other.(resetConnectionFault)
	return ok && f == o
}

// blockLinkFault stops traffic one way, from -> to.
type blockLinkFault struct{ From, To sys.Addr }

func (f blockLinkFault) Apply(s *Sim) {
	id := s.network.blockDirection([]sys.Addr{f.From}, []sys.Addr{f.To})
	s.trace.Note(EnFault, s.now, "", fmt.Sprintf("block %s -> %s rule=%d", f.From, f.To, id), s.current)
}

func (f blockLinkFault) HashInto(w io.Writer) {
	h := hashTag(w, 'B')
	h.node(f.From)
	h.node(f.To)
}

func (f blockLinkFault) String() string {
	return fmt.Sprintf("block %s -> %s", f.From, f.To)
}

func (f blockLinkFault) Equal(other any) bool {
	o, ok := other.(blockLinkFault)
	return ok && f == o
}

// quiesceFault makes the network perfect: no rules, no loss, no dup, FIFO.
// Only for the liveness phase. Heal(0) goes back to the config instead.
type quiesceFault struct{}

func (quiesceFault) Apply(s *Sim) {
	s.network.perfectify()
}

func (quiesceFault) HashInto(w io.Writer) {
	hashTag(w, 'Q')
}

func (quiesceFault) String() string {
	return "quiesce"
}

func (quiesceFault) Equal(other any) bool {
	_, ok := other.(quiesceFault)
	return ok
}
