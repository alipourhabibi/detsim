package sim

import (
	"testing"
)

// A point that is on fires every visit. A point that is off never fires.
//
// Not a coin flip each time. The node has to live with the same bad thing over
// and over, and that is what finds bugs.
func TestBuggifyFiresEveryVisitWhenOn(t *testing.T) {
	s := newSim(testConfig(1), ids(0, 1), noop)
	s.Submit(0, Buggify{Names: []string{"on"}})
	start(s)

	for range 10 {
		if !s.buggify("n0@1", "on") {
			t.Fatal("a point that is on did not fire")
		}
		if s.buggify("n0@1", "off") {
			t.Fatal("a point that is off fired")
		}
	}

	byName := map[string]BuggifyCount{}
	for _, c := range s.BuggifyCounts() {
		byName[c.Name] = c
	}

	if got := byName["on"]; got.Seen != 10 || got.Fired != 10 {
		t.Fatalf("on: seen=%d fired=%d, want 10 and 10", got.Seen, got.Fired)
	}

	// Seen counts every visit, even when the point is off. That is how you
	// tell a point the code never reached from one that is simply not on.
	if got := byName["off"]; got.Seen != 10 || got.Fired != 0 {
		t.Fatalf("off: seen=%d fired=%d, want 10 and 0", got.Seen, got.Fired)
	}
}
