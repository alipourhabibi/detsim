package sim

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/sys"
)

/*
1. Delay
2. FIFO (TCP) vs Reordering links
3. Loss
4. Duplication
5. Partition
	a. Symmetric split
	b. Asymmetric
	c. Bridge
	d. Flaky link

Configurable:
1. Delay distribution
2. Loss probability
3. Duplication probability
4. Partition predicate supporting asymmetric splits
5. FIFO/Reordering toggle
*/

type DelayKind uint8

const (
	DelayConstant DelayKind = iota
	DelayUniform
)

type DelaySpec struct {
	Kind   DelayKind // "constant", "uniform"
	Base   Duration  // fixed latency added to every sample
	Spread Duration  // width of the draw, so samples land in [Base, Base+Spread)
}

// String is the text form of 10.3: const:<us> or uniform:<base>:<spread>.
func (d DelaySpec) String() string {
	if d.Kind == DelayConstant {
		return fmt.Sprintf("const:%d", d.Base)
	}
	return fmt.Sprintf("uniform:%d:%d", d.Base, d.Spread)
}

// parseDelay reads what DelaySpec.String wrote.
func parseDelay(s string) (DelaySpec, error) {
	parts := strings.Split(s, ":")
	num := func(p string) (Duration, error) {
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("bad delay %q", s)
		}
		return Duration(n), nil
	}
	switch {
	case len(parts) == 2 && parts[0] == "const":
		b, err := num(parts[1])
		return DelaySpec{Kind: DelayConstant, Base: b}, err
	case len(parts) == 3 && parts[0] == "uniform":
		b, err1 := num(parts[1])
		sp, err2 := num(parts[2])
		if err1 != nil || err2 != nil {
			return DelaySpec{}, fmt.Errorf("bad delay %q", s)
		}
		return DelaySpec{Kind: DelayUniform, Base: b, Spread: sp}, nil
	}
	return DelaySpec{}, fmt.Errorf("bad delay %q", s)
}

func (d DelaySpec) check() error {
	if d.Base < 0 || d.Spread < 0 || d.Kind > DelayUniform {
		return fmt.Errorf("bad delay %s", d)
	}
	return nil
}

// Sample draws one delay. A constant delay takes no draw.
func (d DelaySpec) Sample(r Rand) Duration {
	if d.Kind == DelayConstant || d.Spread <= 0 {
		return d.Base
	}
	return d.Base + Duration(r.Int64N(int64(d.Spread)))
}

// LinkConfig is what a link does to a message: delay, loss and duplication in
// parts per million, and FIFO or reordering.
type LinkConfig struct {
	Delay   DelaySpec
	LossPPM uint32
	DupPPM  uint32
	Reorder bool
}

// defaultLink is the base of a link no Link input matches: 1 ms, FIFO,
// perfect. Zero delay invites tight loops.
var defaultLink = LinkConfig{Delay: DelaySpec{Kind: DelayConstant, Base: Millisecond}}

// loopback is a machine's link to itself: instant, perfect, and not matched
// by selectors, so * * 40ms doesn't slow a machine's own traffic.
var loopback = LinkConfig{}

// overlay is what faults lay over a link's base. A nil field leaves the base
// value.
type overlay struct {
	loss, dup *uint32
	reorder   *bool
}

func (o overlay) on(c LinkConfig) LinkConfig {
	if o.loss != nil {
		c.LossPPM = *o.loss
	}
	if o.dup != nil {
		c.DupPPM = *o.dup
	}
	if o.reorder != nil {
		c.Reorder = *o.reorder
	}
	return c
}

type link struct {
	overlay overlay
	epoch   uint64 // the connection: bumped on a reset
}

type RuleID uint64

// rule is one reachability rule: it blocks every pair it matches. Rules are
// walked in order and the last match wins, so an allow rule can be added
// later. A rule is sets of machine names, so it is data.
type rule struct {
	kind     string // partition, isolate or block, for World
	id       RuleID
	from, to map[sys.Addr]bool
	both     bool // also to -> from
	any      sys.Addr
	block    bool
}

func (r rule) matches(from, to sys.Addr) bool {
	if r.any != "" {
		return from == r.any || to == r.any
	}
	if r.from[from] && r.to[to] {
		return true
	}
	return r.both && r.from[to] && r.to[from]
}

type pair struct{ from, to sys.Addr }

// Network holds every link, made the first time a pair talks, the Link
// inputs that give links their base, and the reachability rules.
type Network struct {
	links  map[pair]*link
	bases  []Link // Link inputs in the order they were applied
	labels func(sys.Addr) map[string]string

	rules  []rule
	nextID RuleID
}

func newNetwork(labels func(sys.Addr) map[string]string) *Network {
	return &Network{
		links:  map[pair]*link{},
		labels: labels,
		nextID: 1, // rule 0: heal everything
	}
}

// matchSel says if selector sel names machine m: *, the name, or key=value
// for a label. The outside matches * and @outside.
func (n *Network) matchSel(sel string, m sys.Addr) bool {
	if sel == "*" || sel == string(m) {
		return true
	}
	k, v, ok := strings.Cut(sel, "=")
	return ok && m != sys.Outside && n.labels(m)[k] == v
}

func (n *Network) link(from, to sys.Addr) *link {
	p := pair{from, to}
	l, ok := n.links[p]
	if !ok {
		l = &link{}
		n.links[p] = l
	}
	return l
}

// config is the link's base, from the last matching Link input, with the
// fault overlay on top. Selectors are checked now, against the machines that
// exist now, so a machine booted later gets the rules that match it.
func (n *Network) config(from, to sys.Addr) LinkConfig {
	if from == to {
		return loopback
	}
	base := defaultLink
	for _, b := range n.bases {
		if n.matchSel(b.From, from) && n.matchSel(b.To, to) {
			base = b.Config
		}
	}
	return n.link(from, to).overlay.on(base)
}

func (n *Network) reachable(from, to sys.Addr) bool {
	if from == to {
		return true // loopback is never blocked.
	}
	ok := true
	for _, r := range n.rules {
		if r.matches(from, to) {
			ok = !r.block // last match wins
		}
	}
	return ok
}

func set(ms []sys.Addr) map[sys.Addr]bool {
	out := make(map[sys.Addr]bool, len(ms))
	for _, m := range ms {
		out[m] = true
	}
	return out
}

func (n *Network) addRule(r rule) RuleID {
	r.id = n.nextID
	r.block = true
	n.nextID++
	n.rules = append(n.rules, r)
	return r.id
}

func (n *Network) partition(a, b []sys.Addr) RuleID {
	return n.addRule(rule{kind: "partition", from: set(a), to: set(b), both: true})
}

func (n *Network) block(from, to []sys.Addr) RuleID {
	return n.addRule(rule{kind: "block", from: set(from), to: set(to)})
}

func (n *Network) isolate(m sys.Addr) RuleID {
	return n.addRule(rule{kind: "isolate", any: m})
}

// heal removes one rule, or with 0 every rule and every overlay, so each link
// has its own base again. false if there is no such rule.
func (n *Network) heal(id RuleID) bool {
	if id == 0 {
		n.rules = n.rules[:0]
		for _, l := range n.links {
			l.overlay = overlay{}
		}
		return true
	}
	for i, r := range n.rules {
		if r.id == id {
			n.rules = append(n.rules[:i], n.rules[i+1:]...)
			return true
		}
	}
	return false
}

// quiesce makes the network perfect, for liveness checks: no rules, and loss
// 0, dup 0 and FIFO on every link. Delay stays.
func (n *Network) quiesce(machines []sys.Addr) {
	n.rules = n.rules[:0]
	var zero uint32
	fifo := false
	perfect := overlay{loss: &zero, dup: &zero, reorder: &fifo}
	all := append([]sys.Addr{sys.Outside}, machines...)
	for _, a := range all {
		for _, b := range all {
			if a != b {
				n.link(a, b).overlay = perfect
			}
		}
	}
}

// degrade lays d over every link whose ends match its selectors.
func (n *Network) degrade(d Degrade, machines []sys.Addr) {
	all := append([]sys.Addr{sys.Outside}, machines...)
	for _, a := range all {
		for _, b := range all {
			if a == b || !n.matchSel(d.From, a) || !n.matchSel(d.To, b) {
				continue
			}
			o := &n.link(a, b).overlay
			if d.Loss != nil {
				o.loss = d.Loss
			}
			if d.Dup != nil {
				o.dup = d.Dup
			}
			if d.Reorder != nil {
				o.reorder = d.Reorder
			}
		}
	}
}

// reset models a TCP reset. A connection carries both directions, so every
// flow between the two machines loses what is in flight, and starts FIFO
// ordering again from here.
func (n *Network) reset(a, b sys.Addr) {
	n.link(a, b).epoch++
	n.link(b, a).epoch++
}
