// Package minidocker is a tiny container engine written as an ordinary detsim
// program. It is the new design's acceptance test: it runs inside itself, and nothing
// in sim knows it exists.
//
// The engine takes two commands as messages:
//
//	run <image> <name>   start a container: a child process, with a volume
//	                     named <name>.data mounted as "data"
//	stop <name>          kill a container and everything it started
//
// It keeps a table of its containers, notes every start and exit, and shows
// the table through Inspect.
package minidocker

import (
	"maps"
	"slices"
	"strings"

	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// Images the Loader knows.
const (
	ImageDocker = "docker"
	ImageShop   = "shop"
)

// Loader loads the engine and the shop.
var Loader = sim.Programs{
	ImageDocker: func([]byte) sys.Program { return &Docker{containers: map[string]sys.Addr{}} },
	ImageShop:   func([]byte) sys.Program { return Shop{} },
}

// Docker is the engine. Its state is volatile: a restarted machine runs a
// fresh engine with no containers.
type Docker struct {
	containers map[string]sys.Addr // name to address
}

func (d *Docker) OnStart(ctx sys.Ctx) {
	ctx.Note("start", string(ctx.Self()), "engine up")
}

func (d *Docker) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	f := strings.Fields(string(data))
	switch {
	case len(f) == 3 && f[0] == "run":
		image, name := f[1], f[2]
		if _, ok := d.containers[name]; ok {
			ctx.Note("refused", name, "already running")
			return
		}
		vol := name + ".data"
		ctx.CreateVolume(vol) // nothing if it is there from an earlier run
		addr := ctx.Spawn(sys.SpawnSpec{Image: image, Name: name, Mounts: map[string]string{"data": vol}})
		d.containers[name] = addr
		ctx.Note("run", string(addr), "image "+image+", owner "+string(ctx.Self()))
	case len(f) == 2 && f[0] == "stop":
		addr, ok := d.containers[f[1]]
		if !ok {
			ctx.Note("refused", f[1], "no such container")
			return
		}
		ctx.Kill(addr)
	default:
		ctx.Note("refused", string(data), "bad command from "+string(from))
	}
}

func (d *Docker) OnTimer(sys.Ctx, string) {}

func (d *Docker) OnChildExit(ctx sys.Ctx, child sys.Addr, exit sys.Exit) {
	for name, addr := range d.containers {
		if addr == child {
			delete(d.containers, name)
		}
	}
	ctx.Note("exit", string(child), exit.Reason.String()+" "+exit.Detail)
}

// Inspect shows the container table, sorted by name.
func (d *Docker) Inspect(sys.View) []sys.Panel {
	p := sys.Panel{Title: "containers", Kind: "table", Columns: []string{"name", "address"}}
	for _, name := range slices.Sorted(maps.Keys(d.containers)) {
		p.Rows = append(p.Rows, []string{name, string(d.containers[name])})
	}
	return []sys.Panel{p}
}

// Shop writes two keys when it starts, one synced and one not, named after
// its own address.
//
// Each run gets its own keys because Sync flushes the whole volume, as fsync
// does: the second run's Sync makes the first run's unsynced key durable.
type Shop struct{}

// Keys gives the synced and the unsynced key of the shop at addr.
func Keys(addr sys.Addr) (synced, unsynced string) {
	return string(addr) + " order-1", string(addr) + " order-2"
}

func (Shop) OnStart(ctx sys.Ctx) {
	synced, unsynced := Keys(ctx.Self())
	v := ctx.Volume("data")
	v.Put(synced, []byte("paid"))
	v.Sync()
	v.Put(unsynced, []byte("in the cart"))
	ctx.Note("write", synced+", "+unsynced, "only the first is synced")
}

func (Shop) OnMessage(sys.Ctx, sys.Addr, []byte)     {}
func (Shop) OnTimer(sys.Ctx, string)                 {}
func (Shop) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

// Times of the scenario's steps.
const (
	TRunInner  = sim.Time(10 * sim.Millisecond)
	TRunShop   = sim.Time(20 * sim.Millisecond)
	TStopInner = sim.Time(30 * sim.Millisecond)
	TRunAgain  = sim.Time(40 * sim.Millisecond)
	TShopAgain = sim.Time(50 * sim.Millisecond)
	TCrash     = sim.Time(60 * sim.Millisecond)
	TRestarted = sim.Time(80 * sim.Millisecond)
	TEnd       = sim.Time(100 * sim.Millisecond)
)

// Scenario builds the acceptance run for seed and submits every input:
//
//  1. server-1 boots the engine.
//  2. run docker inner, then run shop shop on the inner engine:
//     server-1/inner#1/shop#1, which writes its keys.
//  3. stop inner on the outer engine: shop dies too, and the outer engine is
//     told.
//  4. The same again: server-1/inner#2/shop#1.
//  5. server-1 crashes for 10 ms, and comes back as incarnation 2.
func Scenario(seed uint64, observers ...sim.Observer) *sim.Sim {
	s := sim.New(sim.Config{Seed: seed, MaxEvents: 100_000, Loader: Loader, Observers: observers, HashState: true})
	send := func(at sim.Time, to sys.Addr, cmd string) { s.Submit(at, sim.Send{To: to, Data: []byte(cmd)}) }

	// a jittery network, so the seed matters
	s.Submit(0, sim.Link{From: "*", To: "*", Config: sim.LinkConfig{
		Delay: sim.DelaySpec{Kind: sim.DelayUniform, Base: 100 * sim.Microsecond, Spread: 900 * sim.Microsecond}}})
	s.Submit(0, sim.Boot{Name: "server-1", Image: ImageDocker})
	send(TRunInner, "server-1", "run docker inner")
	send(TRunShop, "server-1/inner#1", "run shop shop")
	send(TStopInner, "server-1", "stop inner")
	send(TRunAgain, "server-1", "run docker inner")
	send(TShopAgain, "server-1/inner#2", "run shop shop")
	s.Submit(TCrash, sim.Crash{Machine: "server-1", Downtime: 10 * sim.Millisecond})
	return s
}
