package maslave

import "testing"

// every message reads back as what was written
func TestMessageRoundTrip(t *testing.T) {
	for _, m := range []any{Ping{Round: 3}, Pong{Round: 1 << 63}} {
		got, err := Decode(Encode(m))
		if err != nil || got != m {
			t.Fatalf("Decode(Encode(%v)) = %v, %v", m, got, err)
		}
	}
	if _, err := Decode([]byte("pang 1")); err == nil {
		t.Fatal("a bad message decoded")
	}
}
