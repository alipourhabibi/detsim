package sys_test

import (
	"testing"

	"github.com/alipourhabibi/detsim/sys"
	"github.com/alipourhabibi/detsim/sys/systest"
)

// Turn is the program-side version of the kernel's stale Ctx guard.
func TestTurnPanicsOutsideCallback(t *testing.T) {
	var turn sys.Turn

	defer func() {
		if recover() == nil {
			t.Fatal("Turn.Ctx() outside a callback did not panic")
		}
	}()
	_ = turn.Ctx()
}

func TestTurnReturnsCtxInsideCallback(t *testing.T) {
	var turn sys.Turn
	ctx := systest.New("n0")

	turn.Enter(ctx)
	if got := turn.Ctx(); got != ctx {
		t.Fatal("Turn returned a different Ctx")
	}
	turn.Leave()

	defer func() {
		if recover() == nil {
			t.Fatal("Turn.Ctx() after Leave did not panic")
		}
	}()
	_ = turn.Ctx()
}
