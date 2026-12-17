package sim

import (
	"bytes"
	"testing"
)

func TestFaultHashAgreesWithEqual(t *testing.T) {
	faults := []Fault{
		crashFault{Node: n(1)},
		crashFault{Node: n(1), WipeDisk: true},
		crashFault{Node: n(1), Downtime: 500},
		crashFault{Node: n(2)},
		pauseFault{Node: n(1), Duration: 10},
		pauseFault{Node: n(1), Duration: 20},
		restartFault{Node: n(1)},
		restartFault{Node: n(2)},
		resumeFault{Node: n(1)},
		resumeFault{Node: n(1), Token: 2},
		healFault{ID: 0},
		healFault{ID: 3},
		isolateFault{Node: n(1)},
		partitionFault{A: ids(1, 2), B: ids(3)},
		partitionFault{A: ids(1), B: ids(2, 3)},
		lossLinkFault{From: n(0), To: n(1), DropPPM: 100},
		duplicateLinkFault{From: n(0), To: n(1), DuplicatePPM: 100},
		resetConnectionFault{From: n(0), To: n(1)},
	}

	for i, a := range faults {
		for j, b := range faults {
			sameHash := hashOf(a) == hashOf(b)
			if sameHash != a.Equal(b) {
				t.Errorf("faults[%d]=%v vs faults[%d]=%v: hashEqual=%v Equal=%v",
					i, a, j, b, sameHash, a.Equal(b))
			}
		}
	}
}

func TestHasherFieldWidths(t *testing.T) {
	cases := []struct {
		name  string
		write func(*hasher)
		want  int
	}{
		{"u64", func(h *hasher) { h.u64(1) }, 8},
		{"i64", func(h *hasher) { h.i64(-1) }, 8},
		{"node", func(h *hasher) { h.node(n(3)) }, 8 + 2}, // length prefix, "n3"
		{"dur", func(h *hasher) { h.dur(5) }, 8},
		{"rule", func(h *hasher) { h.rule(2) }, 8},
		{"bool", func(h *hasher) { h.bool(true) }, 1},
		{"nodes", func(h *hasher) { h.nodes(ids(1, 2)) }, 8 + 10 + 10}, // length prefix
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			h := hashTag(&b, 'X')
			tc.write(&h)
			if got := b.Len() - 1; got != tc.want { // minus the tag
				t.Fatalf("%s wrote %d bytes, want %d", tc.name, got, tc.want)
			}
		})
	}
}
