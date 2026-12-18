package trace

import (
	"bytes"
	"fmt"
	"io"
	"strings"

	"github.com/alipourhabibi/detsim/sim"
)

// Divergence is the first place two runs' records differ.
type Divergence struct {
	Index    int // in the hashed records, notes and state left out
	A, B     sim.Record
	AMissing bool // A ended first
	BMissing bool // B ended first

	a, b []sim.Record
}

// hashed leaves out the kinds the run hash leaves out, so a run that gained a
// Note does not diverge.
func hashed(rs []sim.Record) []sim.Record {
	out := make([]sim.Record, 0, len(rs))
	for _, r := range rs {
		if r.Kind.Hashed() {
			out = append(out, r)
		}
	}
	return out
}

// FirstDivergence finds the first record where two runs disagree. nil if they
// are the same. Both recorders should keep everything, or the same window.
func FirstDivergence(a, b *Recorder) *Divergence {
	ra, rb := hashed(a.Records()), hashed(b.Records())
	n := min(len(ra), len(rb))
	for i := range n {
		if !recordsEqual(ra[i], rb[i]) {
			return &Divergence{Index: i, A: ra[i], B: rb[i], a: ra, b: rb}
		}
	}
	if len(ra) == len(rb) {
		return nil
	}
	d := &Divergence{Index: n, a: ra, b: rb}
	if len(ra) > n {
		d.A = ra[n]
		d.BMissing = true
	}
	if len(rb) > n {
		d.B = rb[n]
		d.AMissing = true
	}
	return d
}

// recordsEqual compares the fields the hash does. N is left out: it counts
// notes.
func recordsEqual(x, y sim.Record) bool {
	return x.Kind == y.Kind && x.At == y.At && x.Event == y.Event && x.Parent == y.Parent &&
		x.Proc == y.Proc && x.Peer == y.Peer && x.Name == y.Name && x.Object == y.Object &&
		x.Detail == y.Detail && bytes.Equal(x.Data, y.Data)
}

// Report writes the shared prefix, the diverging record and what follows,
// with ctx records of context on each side.
func (d *Divergence) Report(w io.Writer, ctx int) error {
	var sb strings.Builder
	fmt.Fprintf(&sb, "diverged at record %d\n\n", d.Index)

	fmt.Fprintln(&sb, "shared prefix:")
	for i := max(d.Index-ctx, 0); i < d.Index; i++ {
		fmt.Fprintf(&sb, "  %s\n", d.a[i])
	}

	fmt.Fprintln(&sb, "\ndiverging record:")
	fmt.Fprintf(&sb, "  A: %s\n", side(d.A, d.AMissing))
	fmt.Fprintf(&sb, "  B: %s\n", side(d.B, d.BMissing))

	fmt.Fprintln(&sb, "\nafter:")
	for i := d.Index + 1; i <= d.Index+ctx; i++ {
		fmt.Fprintf(&sb, "  A: %s\n  B: %s\n", at(d.a, i), at(d.b, i))
	}

	_, err := io.WriteString(w, sb.String())
	return err
}

func side(r sim.Record, missing bool) string {
	if missing {
		return "<end of trace>"
	}
	return r.String()
}

func at(rs []sim.Record, i int) string {
	if i < 0 || i >= len(rs) {
		return "<end>"
	}
	return rs[i].String()
}

// CompareRuns says how two runs differ, from their hashes and event counts.
// Same hash: identical. Same count, different hash: content diverged.
// Different count: control flow diverged.
func CompareRuns(a, b *sim.Sim) string {
	if a.Hash() == b.Hash() {
		return "identical"
	}
	if a.EventCount() == b.EventCount() {
		return "content diverged"
	}
	return "flow diverged"
}
