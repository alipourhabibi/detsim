package sim

import (
	"hash/fnv"
	"math/rand/v2"

	"github.com/alipourhabibi/detsim/sys"
)

// Rand is sys's: programs must not reach float rand.
type Rand = sys.Rand

var _ Rand = (*rand.Rand)(nil)

// Stream ids. APPEND ONLY, never renumber, never reuse. Every id is a
// separate PCG sequence, so adding a stream leaves every existing seed
// producing exactly the run it produced before.
const (
	StreamDelay uint64 = iota + 1
	StreamLoss
	StreamDup
	StreamFault
	StreamWorkload
	StreamClock
	StreamSwarm // for the caller: draws a different PlanConfig per seed
	// next concern stream goes here
)

// procStream is a stable handle. reseed swaps the inner *rand.Rand, so a Rand
// handed out before a restart keeps working and starts drawing from the new
// sequence.
type procStream struct {
	r *rand.Rand
}

func (n *procStream) Int64N(x int64) int64 {
	return n.r.Int64N(x)
}

type streams struct {
	seed uint64

	delay    *rand.Rand
	loss     *rand.Rand
	dup      *rand.Rand
	fault    *rand.Rand
	workload *rand.Rand
}

func newStreams(seed uint64) *streams {
	return &streams{
		seed:     seed,
		delay:    NewStream(seed, StreamDelay),
		loss:     NewStream(seed, StreamLoss),
		dup:      NewStream(seed, StreamDup),
		fault:    NewStream(seed, StreamFault),
		workload: NewStream(seed, StreamWorkload),
	}
}

// proc gives the stream of a process identity, such as n0@2.
//
// The identity holds the machine's incarnation, so a restarted machine draws a
// fresh sequence. Without that, a machine that crash-loops replays the same
// election timeouts every time, and whole interleavings become unreachable.
func (s *streams) proc(identity string) *rand.Rand {
	return NewStream(s.seed, procStreamID(identity))
}

// procStreamID is fnv64a("proc" 0x00 identity). Never change it: every saved
// run depends on it.
func procStreamID(identity string) uint64 {
	h := fnv.New64a()
	h.Write([]byte("proc\x00"))
	h.Write([]byte(identity))
	return h.Sum64()
}

func NewStream(seed, id uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, id))
}
