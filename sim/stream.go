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
	StreamDelay uint64 = iota + 1 // reserved: messages have their own streams now.
	StreamLoss                    // reserved
	StreamDup                     // reserved
	StreamFault
	StreamWorkload
	StreamClock
	StreamSwarm // for the caller: draws a different PlanConfig per seed
	// next concern stream goes here
)

type streams struct {
	seed uint64

	fault    *rand.Rand
	workload *rand.Rand

	// scratch is reseeded for every message, so a message's stream costs no
	// allocation.
	scratch    *rand.PCG
	scratchRnd *rand.Rand
}

func newStreams(seed uint64) *streams {
	pcg := rand.NewPCG(seed, 0)
	return &streams{
		seed:       seed,
		fault:      NewStream(seed, StreamFault),
		workload:   NewStream(seed, StreamWorkload),
		scratch:    pcg,
		scratchRnd: rand.New(pcg),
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

// message gives the stream of message number n on the flow from src to dst,
// by identity. It is valid until the next call.
func (s *streams) message(src, dst string, n uint64) Rand {
	s.scratch.Seed(s.seed, messageStreamID(src, dst, n))
	return s.scratchRnd
}

// messageStreamID is fnv64a("flow" 0x00 src 0x00 dst 0x00 u64le(n)). Never
// change it: every saved run depends on it.
func messageStreamID(src, dst string, n uint64) uint64 {
	h := fnvOffset
	for _, part := range []string{"flow", src, dst} {
		for i := range len(part) {
			h = (h ^ uint64(part[i])) * fnvPrime
		}
		h *= fnvPrime // the 0x00 separator: xor with 0 leaves h as it is
	}
	for range 8 {
		h = (h ^ (n & 0xff)) * fnvPrime
		n >>= 8
	}
	return h
}

func NewStream(seed, id uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, id))
}
