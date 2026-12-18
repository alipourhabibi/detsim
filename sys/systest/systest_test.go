package systest_test

import (
	"testing"

	"github.com/alipourhabibi/detsim/sys"
	"github.com/alipourhabibi/detsim/sys/systest"
)

// counter is a program: it counts the messages it gets on its volume, syncs,
// and answers each with the count so far.
type counter struct{}

func (counter) OnStart(ctx sys.Ctx) { ctx.SetTimer("tick", sys.Second) }

func (counter) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	v := ctx.Volume("data")
	n, _ := v.Get("count")
	n = append(n, '+')
	v.Put("count", n)
	v.Sync()
	ctx.Send(from, n)
}

func (counter) OnTimer(sys.Ctx, string)                 {}
func (counter) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

// A program tested with the fake alone: no sim, no kernel.
func TestProgramWithFakeCtx(t *testing.T) {
	ctx := systest.New("server-1")
	var p sys.Program = counter{}

	p.OnStart(ctx)
	p.OnMessage(ctx, "client-1", []byte("hi"))
	p.OnMessage(ctx, "client-1", []byte("hi"))

	if got := ctx.Ops("set-timer"); len(got) != 1 || got[0].After != sys.Second {
		t.Fatalf("timers %+v, want one of 1s", got)
	}
	sent := ctx.Ops("send")
	if len(sent) != 2 || sent[1].To != "client-1" || string(sent[1].Data) != "++" {
		t.Fatalf("sent %+v", sent)
	}
	ctx.Volumes["data"].Crash()
	if v, _ := ctx.Volume("data").Get("count"); string(v) != "++" {
		t.Fatalf("count after crash = %q, want the synced ++", v)
	}
}

// Spawn names children as the kernel does: parent/name#n, per name.
func TestSpawnNames(t *testing.T) {
	ctx := systest.New("server-1")
	a := ctx.Spawn(sys.SpawnSpec{Image: "docker"})
	b := ctx.Spawn(sys.SpawnSpec{Image: "docker", Name: "inner"})
	c := ctx.Spawn(sys.SpawnSpec{Image: "docker"})
	if a != "server-1/docker#1" || b != "server-1/inner#1" || c != "server-1/docker#2" {
		t.Fatalf("names %s %s %s", a, b, c)
	}
}
