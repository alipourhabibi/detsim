package hunt

import (
	"cmp"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// Scheduled is one input at one time.
type Scheduled struct {
	At sim.Time
	In sim.Input
}

// Skew is one machine's clock offset, for its Boot.
type Skew struct {
	Machine sys.Addr
	Skew    sim.Duration
}

// Plan is a run's input log before it runs: the world, the buggify points,
// the clock skews and the faults, drawn before the run starts.
type Plan struct {
	// Setup builds the world: Boot, Link and VolumeCreate inputs at time 0.
	// The harness gives it; shrinking and the corpus leave it alone.
	Setup   []sim.Input
	Buggify []string // buggifies on for this run. Sorted.
	Skew    []Skew   // replaces the Skew of the Boot for that machine
	Inputs  []Scheduled
}

// Apply submits the plan to a Sim that has not run: Buggify first, so OnStart
// already sees it, then the setup with the skews, then the inputs.
func (p *Plan) Apply(s *sim.Sim) {
	if len(p.Buggify) > 0 {
		s.Submit(0, sim.Buggify{Names: p.Buggify})
	}
	for _, in := range p.Setup {
		if b, ok := in.(sim.Boot); ok {
			for _, sk := range p.Skew {
				if sk.Machine == b.Name {
					b.Skew = sk.Skew
				}
			}
			in = b
		}
		s.Submit(0, in)
	}
	for _, f := range p.Inputs {
		s.Submit(f.At, f.In)
	}
}

func (p *Plan) Clone() *Plan {
	return &Plan{
		Setup:   slices.Clone(p.Setup),
		Buggify: slices.Clone(p.Buggify),
		Skew:    slices.Clone(p.Skew),
		Inputs:  slices.Clone(p.Inputs),
	}
}

// Len is how many inputs there are, setup left out.
func (p *Plan) Len() int {
	return len(p.Inputs)
}

func (p *Plan) BuggifyLen() int {
	return len(p.Buggify)
}

func (p *Plan) String() string {
	var b strings.Builder
	for _, f := range p.Inputs {
		fmt.Fprintf(&b, "t=%d %s\n", f.At, f.In)
	}
	for _, sk := range p.Skew {
		fmt.Fprintf(&b, "skew         %s %d\n", sk.Machine, sk.Skew)
	}
	for _, buggify := range p.Buggify {
		fmt.Fprintf(&b, "buggify      %s\n", buggify)
	}
	return b.String()
}

// describes the shape of a generated schedule.
type PlanConfig struct {
	Until   sim.Time     // generate faults up to this instant
	MeanGap sim.Duration // average spacing; smaller means more chaos
	MaxDown int          // never crash or isolate more than this many at once
	Weights Weights

	// MaxDowntime is the longest a crashed node stays down. Each crash picks a
	// random downtime from 1 to this value.
	//
	// Keep it larger than MeanGap. Then a node is often still down when the
	// next fault arrives, so failures overlap. Two nodes down at once finds
	// bugs that two nodes down one after the other never will.
	MaxDowntime sim.Duration
	MaxPause    sim.Duration // longest a pause lasts
	WipeChance  int64        // 1 in N crashes also wipes the disk; 0 means never. The disk is the volume named like the machine.

	// MaxClockSkew sets how far a machine's clock can be from sim time. Each
	// machine gets a fixed offset in [-MaxClockSkew, MaxClockSkew). 0 is none.
	MaxClockSkew sim.Duration
	MaxDropPPM   uint32 // worst loss a drop-link fault can set, in PPM

	// Buggify is every buggify point the protocol has.
	// A name not in this list can never be turned on.
	Buggify []string

	// BuggifyPercent is roughly how many buggify are on.
	// Zero means none, which is how you turn buggify off for a run.
	BuggifyPercent int
}

func (c PlanConfig) String() string {
	return fmt.Sprintf("plan until=%d gap=%d maxdown=%d downtime=%d pause=%d "+
		"wipe=%d drop=%d %s",
		c.Until, c.MeanGap, c.MaxDown, c.MaxDowntime, c.MaxPause,
		c.WipeChance, c.MaxDropPPM, c.Weights)
}

func (c *PlanConfig) setDefaults() {
	if c.MaxDowntime == 0 {
		c.MaxDowntime = c.MeanGap * 3
	}
	if c.MaxPause == 0 {
		c.MaxPause = c.MeanGap * 2
	}
	if c.MaxDropPPM == 0 {
		c.MaxDropPPM = 500_000 // 50%
	}
	if c.MaxDown == 0 {
		c.MaxDown = 1
	}
}

func (c PlanConfig) validate() {
	if c.Until <= 0 {
		panic(fmt.Sprintf("sim: PlanConfig.Until must be positive, got %d", c.Until))
	}
	if c.MeanGap <= 0 {
		panic(fmt.Sprintf("sim: PlanConfig.MeanGap must be positive, got %d", c.MeanGap))
	}
	if c.MaxDown < 0 {
		panic(fmt.Sprintf("sim: PlanConfig.MaxDown must be >= 0, got %d", c.MaxDown))
	}
	if c.MaxDowntime < 0 {
		panic(fmt.Sprintf("sim: MaxDowntime must be >= 0, got %d", c.MaxDowntime))
	}
	if c.MaxPause < 0 {
		panic(fmt.Sprintf("sim: MaxPause must be >= 0, got %d", c.MaxPause))
	}
	if c.MaxClockSkew < 0 {
		panic(fmt.Sprintf("sim: MaxClockSkew must be >= 0, got %d", c.MaxClockSkew))
	}
	if c.WipeChance < 0 {
		panic(fmt.Sprintf("sim: WipeChance must be >= 0, got %d", c.WipeChance))
	}
	if c.MaxDropPPM == 0 || c.MaxDropPPM > 1_000_000 {
		panic(fmt.Sprintf("sim: MaxDropPPM must be 1..1000000, got %d", c.MaxDropPPM))
	}
	if c.BuggifyPercent < 0 || c.BuggifyPercent > 100 {
		panic(fmt.Sprintf("sim: BuggifyPercent must be 0..100, got %d", c.BuggifyPercent))
	}
}

// Weights biases the fault mix.
type Weights struct {
	Crash     int
	Pause     int
	Partition int
	Isolate   int
	DropLink  int
	Heal      int
}

func (w Weights) String() string {
	return fmt.Sprintf("weights crash=%d pause=%d partition=%d isolate=%d "+
		"droplink=%d heal=%d",
		w.Crash, w.Pause, w.Partition, w.Isolate, w.DropLink, w.Heal)
}

func DefaultWeights() Weights {
	return Weights{
		Crash:     4,
		Pause:     2,
		Partition: 3,
		Isolate:   2,
		DropLink:  1,
		Heal:      3,
	}
}

type faultKind uint8

const (
	kindCrash faultKind = iota
	kindPause
	kindPartition
	kindIsolate
	kindDropLink
	kindHeal
)

type weightedKind struct {
	kind faultKind
	upTo int
}

// The entry list is written out in a fixed order rather than built from a map,
// because the order determines which kind each drawn integer maps to. A map
// here would make the same seed produce different plans on different runs.
func (w Weights) table() ([]weightedKind, int) {
	entries := [...]struct {
		kind   faultKind
		weight int
	}{
		{kindCrash, w.Crash},
		{kindPause, w.Pause},
		{kindPartition, w.Partition},
		{kindIsolate, w.Isolate},
		{kindDropLink, w.DropLink},
		{kindHeal, w.Heal},
	}

	out := make([]weightedKind, 0, len(entries))
	total := 0
	for _, e := range entries {
		if e.weight <= 0 {
			continue
		}
		total += e.weight
		out = append(out, weightedKind{kind: e.kind, upTo: total})
	}
	if total == 0 {
		panic("sim: all fault weights are zero")
	}
	return out, total
}

// pick draws one kind from the table.
func pick(r sim.Rand, table []weightedKind, total int) faultKind {
	x := int(r.Int64N(int64(total)))
	for _, e := range table {
		if x < e.upTo {
			return e.kind
		}
	}
	return table[len(table)-1].kind // unreachable: x < total
}

// GeneratePlan draws a fault schedule from r.
//
// r must be a fresh stream derived from streamFault. Nothing here reads the
// live Sim: the generator maintains its own list of which nodes are down,
// because we do not want it to depend on a running sim
func GeneratePlan(cfg PlanConfig, nodes []sys.Addr, seed uint64, r sim.Rand) *Plan {
	cfg.setDefaults()
	cfg.validate()
	if len(nodes) == 0 {
		panic("sim: GeneratePlan with no nodes")
	}

	sorted := slices.Clone(nodes)
	slices.Sort(sorted) // never trust the caller's ordering

	table, total := cfg.Weights.table()
	p := &Plan{
		Buggify: pickBuggify(
			seed, cfg.Buggify, cfg.BuggifyPercent),
	}
	if cfg.MaxClockSkew > 0 {
		// Own stream, so turning skew on does not move any other draw.
		cr := sim.NewStream(seed, sim.StreamClock)
		for _, m := range sorted {
			sk := sim.Duration(cr.Int64N(2*int64(cfg.MaxClockSkew)) - int64(cfg.MaxClockSkew))
			p.Skew = append(p.Skew, Skew{m, sk})
		}
	}

	// list of nodes and when they come back
	downUntil := map[sys.Addr]sim.Time{}
	// isolated nodes stay cut off until a heal-all, and count toward MaxDown
	isolated := map[sys.Addr]bool{}
	out := func() map[sys.Addr]bool {
		m := downMap(downUntil)
		for id := range isolated {
			m[id] = true
		}
		return m
	}

	for at := sim.Time(0); ; {
		at = at.Add(nextGap(r, cfg.MeanGap))
		if at >= cfg.Until {
			break
		}

		// Expire finished downtime before deciding anything.
		for id, until := range downUntil {
			if until <= at {
				delete(downUntil, id)
			}
		}

		switch pick(r, table, total) {
		case kindCrash:
			downtime := sim.Duration(1 + r.Int64N(int64(cfg.MaxDowntime)))
			// always draw, so WipeChance doesn't shift the draws after it
			roll := r.Int64N(max(cfg.WipeChance, 1))
			wipe := cfg.WipeChance > 0 && roll == 0 // disk loss is rare
			// draw first
			node, ok := pickNode(r, sorted, downMap(downUntil))
			if !ok {
				continue
			}
			if o := out(); !o[node] && len(o) >= cfg.MaxDown {
				continue // crashing an isolated node takes no one new out
			}
			p.Inputs = append(p.Inputs, Scheduled{at, sim.Crash{Machine: node, Downtime: downtime}})
			if wipe {
				// until volumes are named, a machine's volume has its name
				p.Inputs = append(p.Inputs, Scheduled{at, sim.VolumeWipe{Name: string(node)}})
			}
			downUntil[node] = at.Add(downtime)

		case kindPause:
			duration := sim.Duration(1 + r.Int64N(int64(cfg.MaxPause)))
			node, ok := pickNode(r, sorted, downMap(downUntil))
			if !ok {
				continue
			}
			p.Inputs = append(p.Inputs, Scheduled{at, sim.Pause{Machine: node, Duration: duration}})

		case kindPartition:
			a, b, ok := splitNodes(r, sorted)
			if !ok {
				continue
			}
			p.Inputs = append(p.Inputs, Scheduled{at, sim.Partition{A: a, B: b}})

		case kindIsolate:
			o := out()
			node, ok := pickNode(r, sorted, o)
			if !ok || len(o) >= cfg.MaxDown {
				continue
			}
			p.Inputs = append(p.Inputs, Scheduled{at, sim.Isolate{Machine: node}})
			isolated[node] = true

		case kindDropLink:
			ppm := uint32(r.Int64N(int64(cfg.MaxDropPPM)))
			from, to, ok := pickPair(r, sorted)
			if !ok {
				continue
			}
			p.Inputs = append(p.Inputs,
				Scheduled{at, sim.Degrade{From: string(from), To: string(to), Loss: &ppm}})

		case kindHeal:
			p.Inputs = append(p.Inputs, Scheduled{at, sim.Heal{}})
			clear(isolated)
		}
	}

	slices.SortStableFunc(p.Inputs, func(x, y Scheduled) int {
		return cmp.Compare(x.At, y.At)
	})
	return p
}

// return the down nodes with a map of node: true
func downMap(downUntil map[sys.Addr]sim.Time) map[sys.Addr]bool {
	out := make(map[sys.Addr]bool, len(downUntil))
	for id := range downUntil {
		out[id] = true
	}
	return out
}

// pickNode chooses uniformly from nodes not currently excluded.
//
// Returns false when every node is excluded; the caller skips that fault rather
// than forcing one, so the draw count stays independent of cluster state.
func pickNode(r sim.Rand, nodes []sys.Addr, exclude map[sys.Addr]bool) (sys.Addr, bool) {
	avail := make([]sys.Addr, 0, len(nodes))
	for _, id := range nodes {
		if !exclude[id] {
			avail = append(avail, id)
		}
	}
	if len(avail) == 0 {
		return "", false
	}
	return avail[r.Int64N(int64(len(avail)))], true
}

// pickPair chooses a distinct ordered pair for directed link faults.
func pickPair(r sim.Rand, nodes []sys.Addr) (sys.Addr, sys.Addr, bool) {
	if len(nodes) < 2 {
		return "", "", false
	}
	i := int(r.Int64N(int64(len(nodes))))
	j := int(r.Int64N(int64(len(nodes) - 1)))
	if j >= i {
		j++ // skip i without a retry loop, so the draw count is fixed
	}
	return nodes[i], nodes[j], true
}

// splitNodes partitions the cluster into two non-empty groups.
//
// Group sizes are drawn first, then membership by shuffle. Both groups are
// sorted so two equivalent splits compare equal.
func splitNodes(r sim.Rand, nodes []sys.Addr) ([]sys.Addr, []sys.Addr, bool) {
	n := len(nodes)
	if n < 2 {
		return nil, nil, false
	}

	k := int(r.Int64N(int64(n-1))) + 1 // 1..n-1, both groups non-empty
	perm := shuffled(r, nodes)

	a := slices.Clone(perm[:k])
	b := slices.Clone(perm[k:])
	slices.Sort(a)
	slices.Sort(b)
	return a, b, true
}

// shuffled returns a Fisher-Yates shuffle of in, leaving in untouched.
func shuffled(r sim.Rand, in []sys.Addr) []sys.Addr {
	out := slices.Clone(in)
	for i := len(out) - 1; i > 0; i-- {
		j := int(r.Int64N(int64(i + 1)))
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// nextGap picks the wait before the next fault.
//
// It adds three random numbers and halves them. The result is usually near the
// middle, never more than 1.5x mean. So the gaps are never very long. But long
// gaps are useful: the protocol needs quiet time to settle. That is why 1 gap
// in 20 is made 10 times bigger.
//
// It always draws 4 random numbers, even when it does not need the 4th. If it
// drew only sometimes, the same seed would give a different plan.
func nextGap(r sim.Rand, mean sim.Duration) sim.Duration {
	m := int64(mean)
	g := (r.Int64N(m) + r.Int64N(m) + r.Int64N(m)) / 2

	if r.Int64N(20) == 0 {
		g *= 10
	}
	return sim.Duration(max(1, g))
}

// pickBuggify decides which points are on for this run.
//
// r here is the buggify stream, not the fault stream.
func pickBuggify(seed uint64, names []string, percent int) []string {
	if percent < 0 || percent > 100 {
		panic(fmt.Sprintf("sim: BuggifyPercent must be 0..100, got %d", percent))
	}

	if percent == 0 || len(names) == 0 {
		return nil
	}

	var on []string
	for _, name := range names {
		if buggifyOn(seed, name, percent) {
			on = append(on, name)
		}
	}

	slices.Sort(on)
	return on
}

// buggifyOn is the yes or no for one point.
func buggifyOn(seed uint64, name string, percent int) bool {
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "%d/%s", seed, name) // a hash write never fails
	return h.Sum64()%100 < uint64(percent)
}
