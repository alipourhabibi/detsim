package pingpong

import "testing"

type fakeNet struct{ n int }

func (f *fakeNet) Send(int, Ball) { f.n++ }

// the wire form keeps IsPing, and reads back what it wrote
func TestBallRoundTrip(t *testing.T) {
	for _, b := range []Ball{{Round: 3, IsPing: true}, {Round: 3}, {Round: 1 << 63}} {
		got, err := Decode(Encode(b))
		if err != nil || got != b {
			t.Fatalf("Decode(Encode(%+v)) = %+v, %v", b, got, err)
		}
	}
	if _, err := Decode([]byte("ping x")); err == nil {
		t.Fatal("a bad ball decoded")
	}
}

// a node answers Count pings, not Count+1
func TestPingDeliverStopsAtCount(t *testing.T) {
	net := &fakeNet{}
	p := New(1, 0, 3, 0, net, false, 50)
	for range 10 {
		p.PingDeliver(0, Ball{IsPing: true})
	}
	if p.Rounds != 3 || net.n != 3 {
		t.Fatalf("rounds=%d pongs=%d, want 3 and 3", p.Rounds, net.n)
	}
}
