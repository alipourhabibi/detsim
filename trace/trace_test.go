package trace

import (
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

func TestRecorderRingWrapsInOrder(t *testing.T) {
	r := NewRecorder(4)
	for i := range 10 {
		r.Observe(sim.Record{N: uint64(i)})
	}
	got := r.Records()
	if len(got) != 4 || r.Count() != 10 {
		t.Fatalf("kept %d of %d, want 4 of 10", len(got), r.Count())
	}
	for i, want := range []uint64{6, 7, 8, 9} {
		if got[i].N != want {
			t.Fatalf("record %d is N=%d, want %d (ring out of order)", i, got[i].N, want)
		}
	}
}

func TestRecorderRingNotYetFull(t *testing.T) {
	r := NewRecorder(8)
	for i := range 3 {
		r.Observe(sim.Record{N: uint64(i)})
	}
	if got := r.Records(); len(got) != 3 {
		t.Fatalf("kept %d, want 3", len(got))
	}
}

func TestRecorderKeepAll(t *testing.T) {
	r := NewRecorder(KeepAll)
	for i := range 20 {
		r.Observe(sim.Record{N: uint64(i)})
	}
	if got := r.Records(); len(got) != 20 {
		t.Fatalf("kept %d, want 20", len(got))
	}
}

func delivery(at sim.Time, from, to string, data string) sim.Record {
	return sim.Record{At: at, Kind: sim.RecHandled, Name: "message", Proc: to + "@1", Peer: from + "@1", Data: []byte(data)}
}

// a broadcast to two machines at the same time is two arrows, not one arrow
// and a count
func TestMermaidKeepsBroadcastArrows(t *testing.T) {
	r := NewRecorder(KeepAll)
	r.Observe(delivery(10, "n0", "n1", "x"))
	r.Observe(delivery(10, "n0", "n2", "x"))
	var b strings.Builder
	if err := r.Mermaid(&b, []sys.Addr{"n0", "n1", "n2"}, MermaidOpts{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "n0->>n2") {
		t.Fatalf("arrow to n2 is missing:\n%s", b.String())
	}
}

// the same retry at different times collapses into one arrow and a count
func TestMermaidCollapsesRetriesOverTime(t *testing.T) {
	r := NewRecorder(KeepAll)
	for i := range 3 {
		r.Observe(delivery(sim.Time(10*(i+1)), "n0", "n1", "x"))
	}
	var b strings.Builder
	if err := r.Mermaid(&b, []sys.Addr{"n0", "n1"}, MermaidOpts{}); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	if n := strings.Count(out, "n0->>n1"); n != 1 {
		t.Fatalf("%d arrows, want 1:\n%s", n, out)
	}
	if !strings.Contains(out, "x3") {
		t.Fatalf("no x3 count:\n%s", out)
	}
}

// a span closes when its timer fires, not only when it is cancelled
func TestMermaidSpanClosesWhenTimerFires(t *testing.T) {
	r := NewRecorder(KeepAll)
	r.Observe(sim.Record{At: 10, Kind: sim.RecTimerSet, Proc: "n1@1", Name: "lease"})
	r.Observe(sim.Record{At: 50, Kind: sim.RecHandled, Proc: "n1@1", Name: "timer:lease"})
	var b strings.Builder
	if err := r.Mermaid(&b, []sys.Addr{"n0", "n1"}, MermaidOpts{SpanTimer: "lease"}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "deactivate n1") {
		t.Fatalf("span never closed:\n%s", b.String())
	}
}

// inputs belong to no machine, so they must not show up in n0's lane
func TestLanesInputNotInFirstLane(t *testing.T) {
	r := NewRecorder(KeepAll)
	r.Observe(sim.Record{At: 10, Kind: sim.RecInput, Name: "node n1 paused; duration: 5"})
	var b strings.Builder
	if err := r.Lanes(&b, []sys.Addr{"n0", "n1"}); err != nil {
		t.Fatal(err)
	}
	line := strings.Split(strings.TrimSpace(b.String()), "\n")[1]
	if !strings.HasPrefix(line, "10      input: node n1 paused") {
		t.Fatalf("input line is %q, want the input text across the lanes", line)
	}
}
