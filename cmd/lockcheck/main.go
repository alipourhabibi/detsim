// Command lockcheck hunts for mutual exclusion violations in the lockserver.
//
//	go run -tags simfaults ./cmd/lockcheck              sweep seeds 1..500
//	go run -tags simfaults ./cmd/lockcheck -seeds 1..10000   sweep further
//	go run ./cmd/lockcheck -seed 1                  replay one seed
//	go run ./cmd/lockcheck -seed 1 -trace all       show the whole trace
//	go run ./cmd/lockcheck -seed 1 -trace history   what the clients saw
//	go run ./cmd/lockcheck -seed 1 -no-shrink       keep the full schedule
//	go run ./cmd/lockcheck -mermaid                 a diagram to paste in an issue
//	go run ./cmd/lockcheck -out report.txt          write the report to a file
//
// Without -tags simfaults the buggify points are compiled out, so the planted
// skip-sync bug can't fire.
//
// Exit codes:
//
//	0  no violation
//	1  found a violation, so it works in a shell loop
//	2  the run was not reproducible, which makes every other result untrustworthy
//	3  bad flags or a file that can't be read or written
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/alipourhabibi/detsim/faults"
	lockharness "github.com/alipourhabibi/detsim/harness/lockserver"
	"github.com/alipourhabibi/detsim/hunt"
	"github.com/alipourhabibi/detsim/protocol/lockserver"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
	"github.com/alipourhabibi/detsim/trace"
)

const (
	exitViolation = 1
	exitNotRepro  = 2
	exitUsage     = 3
)

const (
	clients    = 3
	retryMs    = 100
	leaseMs    = 300
	until      = sim.Time(4 * sim.Second)
	healBudget = 10 * (retryMs + leaseMs) * sim.Millisecond
)

var (
	seeds      = flag.String("seeds", "1..500", "seed range to sweep, as from..to, both included")
	seed       = flag.Int64("seed", -1, "replay one seed instead of sweeping")
	traceMode  = flag.String("trace", "storage", "storage, history, all or none")
	out        = flag.String("out", "", "write the report to this file instead of stdout")
	mermaid    = flag.Bool("mermaid", false, "print a mermaid sequence diagram")
	noShrink   = flag.Bool("no-shrink", false, "skip shrinking, keep the full schedule")
	checkMode  = flag.String("check", "all", "which oracle to run: invariant, history, liveness or all")
	corpusPath = flag.String("corpus", "", "file of known-bad seeds")
	rerun      = flag.Bool("rerun", false, "run only the seeds in -corpus")
)

func main() {
	flag.Parse()

	if !oneOf(*checkMode, "invariant", "history", "liveness", "all") {
		fmt.Fprintf(os.Stderr, "lockcheck: bad -check %q, want invariant, history, liveness or all\n", *checkMode)
		os.Exit(exitUsage)
	}
	if !oneOf(*traceMode, "storage", "history", "all", "none") {
		fmt.Fprintf(os.Stderr, "lockcheck: bad -trace %q, want storage, history, all or none\n", *traceMode)
		os.Exit(exitUsage)
	}
	if !faults.Enabled {
		fmt.Fprintln(os.Stderr, "lockcheck: built without -tags simfaults, the buggify points "+
			"(and the skip-sync bug) are compiled out")
	}

	c := &checker{nodes: []sys.Addr{lockharness.Addr(0)}, states: map[uint64]bool{}} // n0 is the server
	for i := 1; i <= clients; i++ {
		c.nodes = append(c.nodes, lockharness.Addr(i))
	}

	if *rerun {
		os.Exit(c.rerunCorpus())
	}

	if *seed >= 0 {
		os.Exit(c.runOne(uint64(*seed)))
	}
	os.Exit(c.sweep())
}

// checker holds the cluster from the most recent build.
type checker struct {
	nodes []sys.Addr

	mu     sync.Mutex
	states map[uint64]bool // global states seen over the sweep
}

// swarm draws the weather for one seed. Some seeds get a calm network, some
// get a storm. Same seed, same weather.
func (c *checker) swarm(seed uint64) (sim.LinkConfig, hunt.PlanConfig) {
	r := sim.NewStream(seed, sim.StreamSwarm)
	ms := func(n int64) sim.Duration { return sim.Duration(n) * sim.Millisecond }
	weight := func() int { return int(r.Int64N(2) * (1 + r.Int64N(6))) } // off half the time

	net := sim.LinkConfig{
		Delay:   sim.DelaySpec{Kind: sim.DelayUniform, Base: ms(1 + r.Int64N(4)), Spread: ms(1 + r.Int64N(20))},
		LossPPM: uint32(r.Int64N(50_000)), // up to 5 percent
	}
	plan := hunt.PlanConfig{
		Until:       until,
		MeanGap:     ms(50 + r.Int64N(400)),
		MaxDown:     int(1 + r.Int64N(2)),
		MaxDowntime: ms(1 + r.Int64N(leaseMs)),
		MaxPause:    ms(1 + r.Int64N(2*leaseMs)),
		// No disk wipes. A single server that loses its disk loses the lock
		// owner, and no single-server lock survives that, so every wipe of
		// node 0 is a known failure that hides the bug this hunts for.
		WipeChance: 0,
		MaxDropPPM: 200_000,
		Weights: hunt.Weights{
			Crash: weight(), Pause: weight(), Partition: weight(),
			Isolate: weight(), DropLink: weight(), Heal: int(1 + r.Int64N(3)),
		},

		Buggify:        buggifyNames(),
		BuggifyPercent: int(r.Int64N(50)),
	}
	return net, plan
}

func (c *checker) simConfig(seed uint64) sim.Config {
	return sim.Config{
		Seed:      seed,
		MaxEvents: 200_000,
		StateRecs: true, // for the coverage count
	}
}

func (c *checker) createPlan(s uint64, r sim.Rand) *hunt.Plan {
	_, cfg := c.swarm(s)
	p := hunt.GeneratePlan(cfg, c.nodes, s, r)
	c.setup(s, p)
	return p
}

// setup gives a plan its world: the seed's network, the server and the
// clients. A plan from the corpus has none, so it gets it here too.
func (c *checker) setup(s uint64, p *hunt.Plan) {
	net, _ := c.swarm(s)
	p.Setup = append([]sim.Input{sim.Link{From: "*", To: "*", Config: net}}, lockharness.Setup(clients)...)
}

// run is one cluster with what watches it.
type run struct {
	*lockharness.Cluster
	rec *trace.Recorder // nil unless the run is recorded
	cov *hunt.Coverage
}

// newRun builds a cluster for seed s. record keeps every record, for a report.
// Shrinking and sweeping only need pass or fail, so they don't.
func (c *checker) newRun(s uint64, record bool) *run {
	cfg := c.simConfig(s)
	r := &run{cov: hunt.NewCoverage()}
	cfg.Observers = []sim.Observer{r.cov}
	if record {
		r.rec = trace.NewRecorder(trace.KeepAll)
		cfg.Observers = append(cfg.Observers, r.rec)
	}
	r.Cluster = lockharness.Build(cfg, clients, retryMs, leaseMs)
	return r
}

func (c *checker) build(s uint64, p *hunt.Plan, record bool) (*sim.Sim, *run) {
	r := c.newRun(s, record)
	p.Apply(r.Sim)
	return r.Sim, r
}

// sweepBuild is build without the start. Sweep starts it.
func (c *checker) sweepBuild(s uint64, record bool) (*sim.Sim, *run) {
	r := c.newRun(s, record)
	return r.Sim, r
}

// failure is a failed check. kind says which oracle caught it, so shrinking
// can keep the same kind of failure and not switch to another one.
type failure struct {
	kind string
	err  error
}

func (f failure) Error() string { return f.kind + ": " + f.err.Error() }
func (f failure) Unwrap() error { return f.err }

// runErr names an error that came out of a sim run. kind is empty when it
// isn't one of the sim's own errors.
func runErr(err error) failure {
	var inv *sim.InvariantError
	switch {
	case errors.Is(err, sim.ErrMaxEvents):
		return failure{"livelock", err}
	case errors.Is(err, sim.ErrProgramFault), errors.Is(err, sim.ErrHarnessPanic):
		return failure{"panic", err}
	case errors.As(err, &inv):
		return failure{"invariant", err}
	}
	return failure{"", err}
}

func (c *checker) check(s *sim.Sim, cl *run) error {
	only := *checkMode
	defer c.cover(cl)

	if only != "all" && only != "invariant" {
		s.ClearInvariants()
	}

	if err := s.RunUntil(until); err != nil {
		f := runErr(err)
		if f.kind == "" {
			f.kind = "run"
		}
		return f
	}

	if only == "all" || only == "history" {
		if err := cl.CheckHistory(); err != nil {
			return failure{"history", err}
		}
	}

	if only == "all" || only == "liveness" {
		// RunHealed advances the clock, and the history check should see
		// the faulty phase only.
		if err := cl.CheckLiveness(healBudget); err != nil {
			// an invariant or panic during the healed phase is that, not a
			// stuck service
			if f := runErr(err); f.kind != "" {
				return f
			}
			return failure{"liveness", err}
		}
	}

	return nil
}

// kind of a check error, "" if it isn't one
func kind(err error) string {
	var f failure
	if errors.As(err, &f) {
		return f.kind
	}
	return ""
}

func oneOf(s string, options ...string) bool {
	for _, o := range options {
		if s == o {
			return true
		}
	}
	return false
}

// buggifyNames is every buggify point, or none when they are compiled out, so
// a plan doesn't list points that can never fire.
func buggifyNames() []string {
	if !faults.Enabled {
		return nil
	}
	return lockserver.AllBuggify
}

// cover adds the global states of one run to the sweep total.
func (c *checker) cover(r *run) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, st := range r.cov.States() {
		c.states[st] = true
	}
}

// fail shrinks the plan and prints the report. Returns the exit code and the
// plan it reported.
func (c *checker) fail(s uint64, plan *hunt.Plan, err error) (int, *hunt.Plan) {
	small := plan
	if !*noShrink {
		// keep the same kind of failure, or shrinking can trade a liveness
		// bug for an unrelated invariant one
		want := kind(err)
		small = hunt.Shrink(plan, func(p *hunt.Plan) bool {
			sm, scl := c.build(s, p, false)
			got := c.check(sm, scl)
			return got != nil && kind(got) == want
		})
		fmt.Printf("shrunk %d faults to %d, %d buggify to %d\n",
			plan.Len(), small.Len(), plan.BuggifyLen(), small.BuggifyLen())
	}

	// Run it again with the whole trace, for the report.
	sm, scl := c.build(s, small, true)
	if smallErr := c.check(sm, scl); smallErr != nil {
		c.report(s, small, scl, smallErr)
		return exitViolation, small
	}

	fmt.Fprintln(os.Stderr, "\nWARNING: the plan does not reproduce. The run is not deterministic, so nothing here can be trusted.")
	sm, cl := c.build(s, plan, true)
	_ = c.check(sm, cl) // run only for the trace; err is the failure to report
	c.report(s, plan, cl, err)
	return exitNotRepro, plan
}

func (c *checker) report(s uint64, plan *hunt.Plan, cl *run, err error) {
	w, done := openOut()
	defer done()
	// w is buffered: a write error sticks and done reports it once.
	pf := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }

	pf("\nseed %d\n%s\n\n", s, err)

	pf("schedule (%d faults):\n", plan.Len())
	for _, f := range plan.Inputs {
		pf("t=%-8d %s\n", f.At, f.In)
	}
	for _, name := range plan.Buggify {
		pf("buggify  %s\n", name)
	}
	pf("\n")

	writeBuggify(w, cl)

	h := cl.History()
	ok, unknown, open := h.Counts()
	pf("history: %d ops, %d ok, %d unknown, %d open\n\n", h.Len(), ok, unknown, open)

	switch *traceMode {
	case "history":
		pf("history:\n%s", h)
	case "storage":
		pf("storage trace:\n")
		pf("a write with no sync after it, then a rollback, is the bug.\n\n")
		_ = cl.rec.DumpStorage(w)
	case "all":
		_ = cl.rec.Dump(w)
	}

	if *mermaid {
		pf("\nmermaid:\n\n")
		_ = cl.rec.Mermaid(w, c.nodes, trace.MermaidOpts{SpanTimer: "lease", Anchor: cl.Server})
	}

	if *out != "" {
		fmt.Printf("report written to %s\n", *out)
	}
}

// openOut returns where the report goes plus a close function that flushes it
// and says on stderr if any write failed. The close leaves stdout open:
// closing it would break every later Printf.
func openOut() (io.Writer, func()) {
	if *out == "" {
		b := bufio.NewWriter(os.Stdout)
		return b, func() {
			if err := b.Flush(); err != nil {
				fmt.Fprintf(os.Stderr, "lockcheck: writing the report: %v\n", err)
			}
		}
	}
	f, err := os.Create(*out)
	if err != nil {
		fmt.Fprintf(os.Stderr, "lockcheck: cannot write %s: %v\n", *out, err)
		os.Exit(exitUsage)
	}
	b := bufio.NewWriter(f)
	return b, func() {
		if err := errors.Join(b.Flush(), f.Close()); err != nil {
			fmt.Fprintf(os.Stderr, "lockcheck: writing %s: %v\n", *out, err)
		}
	}
}

// replays a single seed
func (c *checker) runOne(s uint64) int {
	plan := c.createPlan(s, sim.NewStream(s, sim.StreamFault))

	sim, cl := c.build(s, plan, false)
	err := c.check(sim, cl)
	if err == nil {
		fmt.Printf("seed %d: clean, %d faults over %d ms\n", s, plan.Len(), until/1000)
		return 0
	}
	code, _ := c.fail(s, plan, err)
	return code
}

// sweep runs the whole range and reports the lowest failing seed.
func (c *checker) sweep() int {
	from, to, err := parseRange(*seeds)
	if err != nil {
		fmt.Fprintf(os.Stderr, "lockcheck: bad -seeds %q: %v\n", *seeds, err)
		return exitUsage
	}

	fmt.Printf("sweeping seeds %d..%d\n", from, to-1)

	f, all := hunt.Sweep(from, to, c.createPlan, c.sweepBuild, c.check)

	// If this number stays small while the range grows, the seeds are not
	// finding new ground.
	fmt.Printf("%d distinct global states seen\n", len(c.states))

	if f == nil {
		fmt.Printf("clean: %d seeds, no violation\n", to-from)
		return 0
	}

	fmt.Printf("failed at seed %d\n", f.Seed)
	if errors.Is(f.Err, hunt.ErrNotReproduced) {
		// nothing to shrink: the plan passes when run again
		fmt.Fprintf(os.Stderr, "\nWARNING: %v\nThe run is not deterministic, so nothing here can be trusted.\n", f.Err)
		return exitNotRepro
	}
	code, small := c.fail(f.Seed, f.Plan, f.Err)

	// Save the shrunk plan for this seed, it reads like a bug report.
	for i := range all {
		if all[i].Seed == f.Seed {
			all[i].Plan = small
		}
	}
	if err := c.saveCorpus(all); err != nil {
		fmt.Fprintf(os.Stderr, "lockcheck: cannot save corpus: %v\n", err)
	}

	if code == exitViolation {
		fmt.Printf("\nreplay with: go run -tags simfaults ./cmd/lockcheck -seed %d\n", f.Seed)
	}
	return code
}

// parseRange reads "from..to" with both ends included, or one seed. It
// returns the half-open range Sweep takes: to is one past the last seed.
func parseRange(s string) (uint64, uint64, error) {
	lo, hi, found := strings.Cut(s, "..")
	if !found {
		n, err := strconv.ParseUint(s, 10, 64)
		return n, n + 1, err
	}
	from, err := strconv.ParseUint(lo, 10, 64)
	if err != nil {
		return 0, 0, err
	}
	to, err := strconv.ParseUint(hi, 10, 64)
	if err != nil {
		return 0, 0, err
	}
	if to < from {
		return 0, 0, fmt.Errorf("empty range")
	}
	return from, to + 1, nil
}

func (c *checker) saveCorpus(fails []hunt.SeedFailure) error {
	if *corpusPath == "" || len(fails) == 0 {
		return nil
	}

	var old []hunt.SeedEntry
	if f, err := os.Open(*corpusPath); err == nil {
		old, err = hunt.LoadCorpus(f)
		_ = f.Close() // read only: a close error loses nothing
		switch {
		case errors.Is(err, hunt.ErrCorpusVersion):
			fmt.Fprintf(os.Stderr, "lockcheck: %v, starting a new corpus\n", err)
			old = nil

		case err != nil:
			return fmt.Errorf("corpus is unreadable, not overwriting: %w", err)
		}
	}

	f, err := os.Create(*corpusPath)
	if err != nil {
		return err
	}

	header := fmt.Sprintf("lockcheck clients=%d retry=%d lease=%d until=%dus\n"+
		"network and plan config are drawn per seed (swarm)", clients, retryMs, leaseMs, until)
	// The close error counts: the corpus is not saved until it succeeds.
	return errors.Join(hunt.SaveCorpus(f, header, hunt.MergeCorpus(old, fails)), f.Close())
}

// rerunCorpus runs only the seeds on file. This is the regression suite
func (c *checker) rerunCorpus() int {
	f, err := os.Open(*corpusPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "lockcheck: %v\n", err)
		return exitUsage
	}
	entries, err := hunt.LoadCorpus(f)
	_ = f.Close() // read only: a close error loses nothing
	if err != nil {
		fmt.Fprintf(os.Stderr, "lockcheck: %v\n", err)
		return exitUsage
	}
	fmt.Printf("rerunning %d seeds from %s\n", len(entries), *corpusPath)

	var failed []uint64
	for _, e := range entries {
		// The saved plan, not a new one from the seed. The seed still drives
		// the network and the nodes.
		plan := e.Plan
		if plan == nil {
			plan = c.createPlan(e.Seed, sim.NewStream(e.Seed, sim.StreamFault))
		}
		c.setup(e.Seed, plan)
		if err := c.check(c.build(e.Seed, plan, false)); err != nil {
			fmt.Printf("  seed %d still fails: %v\n", e.Seed, err)
			failed = append(failed, e.Seed)
		}
	}

	if len(failed) == 0 {
		fmt.Printf("all %d seeds pass\n", len(entries))
		return 0
	}
	fmt.Printf("%d of %d seeds still fail\n", len(failed), len(entries))
	return exitViolation
}

// writeBuggify prints which points the run reached and which fired.
func writeBuggify(w io.Writer, cl *run) {
	counts := cl.Sim.BuggifyCounts()
	if len(counts) == 0 {
		return
	}

	pf := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	pf("buggify:\n")
	for _, b := range counts {
		mark := " "
		if b.Seen > 0 && b.Fired == 0 {
			mark = "." // reached, never fired: this point was off
		}
		if b.Seen == 0 {
			mark = "!" // never reached: the code did not get there
		}
		pf("  %s %-30s seen=%-6d fired=%d\n", mark, b.Name, b.Seen, b.Fired)
	}
	pf("\n")
}
