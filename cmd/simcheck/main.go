package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/alipourhabibi/detsim/examples/minidocker"
	"github.com/alipourhabibi/detsim/harness/pingpong"
	"github.com/alipourhabibi/detsim/sim"
)

// Usage: simcheck -seed=N [-world=pingpong|minidocker]
// Prints: <hash> <eventcount>
func main() {
	seed := flag.Uint64("seed", 1, "simulation seed")
	rounds := flag.Uint64("rounds", 200, "ping-pong rounds")
	world := flag.String("world", "pingpong", "pingpong or minidocker")
	flag.Parse()

	var (
		s   *sim.Sim
		err error
	)
	switch *world {
	case "pingpong":
		// HashState folds program state into the hash too. The jitter makes
		// the seed matter, or every seed is the same run.
		config := sim.Config{
			Seed:      *seed,
			MaxEvents: 1_000_000,
			HashState: true,
		}
		net := sim.LinkConfig{Delay: sim.DelaySpec{Kind: sim.DelayUniform, Spread: 20 * sim.Millisecond}}
		s = pingpong.NewPingPong(config, net, 0, 1, *rounds)
		err = s.RunUntilQuiescent()
	case "minidocker":
		s = minidocker.Scenario(*seed)
		err = s.RunUntil(minidocker.TEnd)
	default:
		fmt.Fprintf(os.Stderr, "simcheck: bad -world %q, want pingpong or minidocker\n", *world)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "run failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("%016x %d\n", s.Hash(), s.EventCount())
}
