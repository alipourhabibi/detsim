// Package trace keeps the records of a run and draws them: a plain dump, the
// durability story, a space-time diagram, a Mermaid sequence diagram, and the
// first place two runs differ.
//
// A Recorder is a sim.Observer. Put it in Config.Observers. The run hash is
// the kernel's, so a run with a recorder and one without hash the same.
package trace

import (
	"fmt"
	"io"
	"strings"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// KeepAll makes a Recorder keep every record.
const KeepAll = -1

// Recorder keeps the records of a run, all of them or the last keep.
type Recorder struct {
	keep    int
	records []sim.Record
	head    int    // ring write position
	count   uint64 // total records ever seen; records may hold fewer
}

// NewRecorder keeps the last keep records, or all with KeepAll.
func NewRecorder(keep int) *Recorder {
	if keep < KeepAll || keep == 0 {
		panic(fmt.Sprintf("trace: keep must be KeepAll or > 0, got %d", keep))
	}
	r := &Recorder{keep: keep}
	if keep > 0 {
		r.records = make([]sim.Record, keep)
	}
	return r
}

// Observe keeps r. The kernel never changes r.Data after the record is made,
// so it is kept without a copy.
func (t *Recorder) Observe(r sim.Record) {
	t.count++
	if t.keep == KeepAll {
		t.records = append(t.records, r)
		return
	}
	t.records[t.head] = r
	t.head = (t.head + 1) % t.keep
}

// Count is every record ever seen, including the ones a ring dropped.
func (t *Recorder) Count() uint64 {
	return t.count
}

// Records returns the kept records, oldest first.
func (t *Recorder) Records() []sim.Record {
	switch {
	case t.keep == KeepAll:
		return t.records
	case t.count < uint64(t.keep): // ring not full yet
		return t.records[:t.count]
	default: // ring is full: rotate it back into order
		out := make([]sim.Record, 0, t.keep)
		out = append(out, t.records[t.head:]...)
		return append(out, t.records[:t.head]...)
	}
}

// Filter returns the kept records for which pred is true.
func (t *Recorder) Filter(pred func(sim.Record) bool) []sim.Record {
	var out []sim.Record
	for _, r := range t.Records() {
		if pred(r) {
			out = append(out, r)
		}
	}
	return out
}

// Dump writes every kept record except step ends, one per line.
func (t *Recorder) Dump(w io.Writer) error {
	for _, r := range t.Records() {
		if r.Kind == sim.RecStepEnd {
			continue
		}
		if _, err := fmt.Fprintln(w, r); err != nil {
			return err
		}
	}
	return nil
}

// DumpStorage prints only the records that decide durability: writes,
// deletes, syncs, rollbacks, wipes, crashes and restarts. For an
// acknowledge-before-durable bug this is the entire investigation.
func (t *Recorder) DumpStorage(w io.Writer) error {
	for _, r := range t.Records() {
		switch r.Kind {
		case sim.RecWrite, sim.RecDelete, sim.RecSync, sim.RecRollback, sim.RecWipe,
			sim.RecMachineCrash, sim.RecRestarted:
			if _, err := fmt.Fprintln(w, r); err != nil {
				return err
			}
		}
	}
	return nil
}

// machine is the machine a record is about, from its Proc identity or, for
// machine-level records, its Name.
func machine(r sim.Record) sys.Addr {
	if r.Proc != "" {
		m, _, _ := strings.Cut(string(sim.AddrOf(r.Proc)), "/")
		return sys.Addr(m)
	}
	switch r.Kind {
	case sim.RecPaused, sim.RecResumed, sim.RecMachineCrash, sim.RecRestarted:
		return sys.Addr(r.Name)
	}
	return ""
}

func peerMachine(r sim.Record) sys.Addr {
	m, _, _ := strings.Cut(string(sim.AddrOf(r.Peer)), "/")
	return sys.Addr(m)
}

// Lanes writes a space-time diagram: one column per machine, time downward,
// messages as arrows between columns.
//
// This is the standard way to draw a distributed run. Reading down a column
// gives one machine's history. Reading an arrow gives a causal link.
func (t *Recorder) Lanes(w io.Writer, machines []sys.Addr) error {
	col := make(map[sys.Addr]int, len(machines))
	for i, id := range machines {
		col[id] = i
	}
	const width = 14
	ew := &errWriter{w: w}

	// header
	ew.printf("%-8s", "time")
	for _, id := range machines {
		ew.printf("%-*s", width, string(id))
	}
	ew.printf("\n")

	for _, r := range t.Records() {
		line := []rune(strings.Repeat(" ", width*len(machines)))
		whole := "" // text for a record with no machine, like an input

		lane := func(id sys.Addr) int {
			if c, ok := col[id]; ok {
				return c
			}
			return -1
		}
		put := func(c int, s string) {
			if c < 0 {
				whole = s
				return
			}
			for i, ch := range []rune(s) {
				if c*width+i < len(line) {
					line[c*width+i] = ch
				}
			}
		}

		m := lane(machine(r))
		switch r.Kind {
		case sim.RecHandled:
			if r.Name == "message" {
				// arrow from sender's column to receiver's column
				from, to := lane(peerMachine(r)), m
				if from < 0 || to < 0 {
					put(to, sim.FormatData(r.Data))
					break
				}
				lo, hi := min(from, to), max(from, to)
				for c := lo*width + 6; c < hi*width+6; c++ {
					line[c] = '-'
				}
				if to > from {
					line[hi*width+6] = '>'
				} else {
					line[lo*width+6] = '<'
				}
				put(to, sim.FormatData(r.Data))
			} else {
				put(m, "* "+strings.TrimPrefix(r.Name, "timer:"))
			}
		case sim.RecInput:
			put(-1, "input: "+r.Name)
		case sim.RecWrite:
			put(m, "write "+r.Name)
		case sim.RecDelete:
			put(m, "delete "+r.Name)
		case sim.RecSync:
			put(m, "SYNC")
		case sim.RecRollback:
			put(m, "ROLLBACK")
		case sim.RecMachineCrash:
			put(m, "## CRASH")
		case sim.RecRestarted:
			put(m, "## up")
		case sim.RecPaused, sim.RecResumed, sim.RecWipe:
			put(m, r.Kind.String())
		case sim.RecDropped:
			if m < 0 {
				continue
			}
			put(m, "x "+r.Detail)
		default:
			continue // sends are implied by their delivery
		}

		if whole != "" {
			ew.printf("%-8d%s\n", r.At, whole)
			continue
		}
		ew.printf("%-8d%s\n", r.At, strings.TrimRight(string(line), " "))
	}
	return ew.err
}

// MermaidOpts keeps protocol names out of the trace code.
//
// SpanTimer is the timer that marks a span on a machine, like a lease: set
// opens it, and cancel, firing or a crash closes it. Empty means no spans.
// Anchor is the machine the notes sit over.
type MermaidOpts struct {
	SpanTimer string
	Anchor    sys.Addr
}

// Mermaid writes a sequence diagram with only the records that carry the
// story: deliveries, durability, lifecycle. Retries are collapsed, because
// twenty identical Acquire arrows say nothing that one arrow and a count does
// not.
func (t *Recorder) Mermaid(w io.Writer, machines []sys.Addr, opts MermaidOpts) error {
	ew := &errWriter{w: w}
	ew.printf("sequenceDiagram\n")
	for _, id := range machines {
		ew.printf("  participant %s\n", id)
	}

	type arrow struct {
		from, to sys.Addr
		label    string
	}
	var (
		lastAt  sim.Time = -1
		repeat  arrow
		repeatN int
		active  = map[sys.Addr]bool{} // machines with an open span
	)

	// line prints one line, with a time marker first when the clock moved
	// since the last printed line, so gaps are visible.
	line := func(at sim.Time, format string, args ...any) {
		if at != lastAt {
			ew.printf("  Note over %s: t=%d\n", opts.Anchor, at)
			lastAt = at
		}
		ew.printf(format, args...)
	}
	flush := func() {
		if repeatN > 1 {
			ew.printf("  Note over %s: (%s x%d)\n", opts.Anchor, repeat.label, repeatN)
		}
		repeatN, repeat = 0, arrow{}
	}
	closeSpan := func(at sim.Time, m sys.Addr) {
		if active[m] {
			flush()
			line(at, "  deactivate %s\n", m)
			delete(active, m)
		}
	}

	for _, r := range t.Records() {
		m := machine(r)
		switch r.Kind {
		case sim.RecHandled:
			if opts.SpanTimer != "" && r.Name == "timer:"+opts.SpanTimer {
				closeSpan(r.At, m)
				continue
			}
			if r.Name != "message" {
				continue
			}
			a := arrow{peerMachine(r), m, sim.FormatData(r.Data)}

			// Collapse a run of identical retries, even across time: records
			// that print nothing don't break the run.
			if a == repeat {
				repeatN++
				continue
			}
			flush()
			repeat, repeatN = a, 1

			line(r.At, "  %s->>%s: %s\n", a.from, a.to, a.label)

		case sim.RecWrite:
			flush()
			line(r.At, "  Note right of %s: write %s\n", m, r.Name)
		case sim.RecDelete:
			flush()
			line(r.At, "  Note right of %s: delete %s\n", m, r.Name)
		case sim.RecSync:
			flush()
			line(r.At, "  Note right of %s: SYNC\n", m)
		case sim.RecRollback:
			flush()
			line(r.At, "  Note over %s: ROLLBACK %s\n", m, r.Detail)
		case sim.RecMachineCrash:
			closeSpan(r.At, m) // a crash clears its timers
			flush()
			line(r.At, "  Note over %s: CRASH\n", m)
		case sim.RecRestarted:
			flush()
			line(r.At, "  Note over %s: restart\n", m)
		case sim.RecTimerSet:
			// setting it again extends the span, it doesn't open a second one
			if opts.SpanTimer != "" && r.Name == opts.SpanTimer && !active[m] {
				flush()
				line(r.At, "  activate %s\n", m)
				active[m] = true
			}
		case sim.RecTimerCancelled:
			if opts.SpanTimer != "" && r.Name == opts.SpanTimer {
				closeSpan(r.At, m)
			}
		}
	}
	flush()
	return ew.err
}

// errWriter keeps the first write error, so a long print checks it once at
// the end.
type errWriter struct {
	w   io.Writer
	err error
}

func (e *errWriter) printf(format string, args ...any) {
	if e.err == nil {
		_, e.err = fmt.Fprintf(e.w, format, args...)
	}
}
