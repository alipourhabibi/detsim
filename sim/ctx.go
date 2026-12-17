package sim

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/alipourhabibi/detsim/sys"
)

// ctx is one turn in the simulation, during which a program acts as one
// process. It implements sys.Ctx.
type ctx struct {
	sim  *Sim
	self sys.Addr
	out  *Effects
	gen  uint64 // sim.events at creation; it guards the program from use after callback

	// pending holds this turn's writes, so a read sees them. nil value = deleted.
	pending map[string][]byte

	done bool // true after the callback that got this ctx returns

	crash         bool     // CrashMachine was called, crash the machine after the drain
	crashDowntime Duration // how long it stays down, 0 for good
}

var _ sys.Ctx = (*ctx)(nil)

// dataMount is the one mount every machine has until volumes are named.
const dataMount = "data"

func (c *ctx) check() {
	if c.done || c.gen != c.sim.events {
		panic("sim: Ctx used outside the callback it was passed to")
	}
}

// --- reads: answered now ---

func (c *ctx) Self() sys.Addr {
	c.check()
	return c.self
}

// skew-aware; not sim.now directly
func (c *ctx) Now() Time {
	c.check()
	return c.sim.nodeNow(c.self)
}

// Rand is this process's stream.
func (c *ctx) Rand() sys.Rand {
	c.check()
	return c.sim.nodeRand(c.self)
}

func (c *ctx) Volume(mount string) sys.Volume {
	c.check()
	if mount != dataMount {
		panic(fmt.Sprintf("sim: %s has no mount %q", c.self, mount))
	}
	return ctxVolume{c}
}

// ctxVolume is a process's view of its volume during one turn.
type ctxVolume struct{ c *ctx }

// Get reads the volume, including writes made earlier in this turn. Other
// processes see those writes only after the turn ends.
func (v ctxVolume) Get(key string) ([]byte, bool) {
	c := v.c
	c.check()
	if b, ok := c.pending[key]; ok {
		if b == nil {
			return nil, false // deleted in this turn
		}
		return bytes.Clone(b), true
	}
	return c.sim.node(c.self).storage.Get(key)
}

// Keys lists the volume's keys, including this turn's writes. Sorted.
func (v ctxVolume) Keys() []string {
	c := v.c
	c.check()

	set := map[string]struct{}{}
	for _, k := range c.sim.node(c.self).storage.Keys() {
		set[k] = struct{}{}
	}
	for k, b := range c.pending {
		if b == nil {
			delete(set, k) // deleted in this turn
		} else {
			set[k] = struct{}{}
		}
	}

	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// --- effects: sends and timers happen when the turn ends ---
//
// Writes go to this turn's view of the volume right away, so a later Get in the
// same turn sees them. Other processes see nothing until the callback returns.
// Sync decides what survives a crash.

// Send copies data, so the caller may reuse its buffer at once.
func (c *ctx) Send(to sys.Addr, data []byte) {
	c.check()
	if to == c.self {
		panic(fmt.Sprintf("sim: %s sent to itself", to))
	}
	if _, ok := c.sim.machines[to]; !ok && to != sys.Outside {
		panic(fmt.Sprintf("sim: %s sent to unknown address %s", c.self, to))
	}
	c.out.buf = append(c.out.buf, Effect{Kind: EfSend, To: to, Data: bytes.Clone(data)})
}

func (c *ctx) SetTimer(name string, after Duration) {
	c.check()
	if after < 0 {
		// check it here, inside the callback, so guard turns it into an error.
		// push would panic later, outside guard, and kill the process.
		panic(fmt.Sprintf("sim: timer %q set with negative delay %d", name, after))
	}
	c.out.buf = append(c.out.buf, Effect{Kind: EfSetTimer, Name: name, After: after})
}

func (c *ctx) CancelTimer(name string) {
	c.check()
	c.out.buf = append(c.out.buf, Effect{Kind: EfCancelTimer, Name: name})
}

func (v ctxVolume) Put(key string, value []byte) {
	c := v.c
	c.check()
	// copy: the program may reuse its buffer
	b := bytes.Clone(value)
	if b == nil {
		b = []byte{} // nil means deleted in pending
	}
	if c.pending == nil {
		c.pending = map[string][]byte{}
	}
	c.pending[key] = b
	c.out.buf = append(c.out.buf, Effect{Kind: EfPut, To: c.self, Key: key, Value: b})
}

func (v ctxVolume) Delete(key string) {
	c := v.c
	c.check()
	if c.pending == nil {
		c.pending = map[string][]byte{}
	}
	c.pending[key] = nil
	c.out.buf = append(c.out.buf, Effect{Kind: EfDelete, To: c.self, Key: key})
}

func (v ctxVolume) Sync() {
	v.c.check()
	v.c.out.buf = append(v.c.out.buf, Effect{Kind: EfSync})
}

// CrashMachine crashes this machine right here, in the middle of the callback.
//
// What the callback did before it still happens: writes reach the disk,
// sends go on the wire, and a Sync before it makes writes durable. Then the
// machine crashes: unsynced writes are lost, its timers are gone and the rest
// of the callback never runs. It comes back after downtime, 0 means it stays
// down.
//
// A crash fault only lands between callbacks, so it can never split one in
// two. Put this behind a Buggify point where a crash hurts, like between two
// writes that must go together, or after a reply and before its write.
func (c *ctx) CrashMachine(downtime Duration) {
	c.check()
	if downtime < 0 {
		panic(fmt.Sprintf("sim: CrashMachine with negative downtime %d", downtime))
	}
	c.crash, c.crashDowntime = true, downtime
	panic(crashHere{})
}

// crashHere stops the callback for CrashMachine. guard catches it, it is no error.
type crashHere struct{}

// Not built yet. Each arrives in its own commit of the new design.

func (c *ctx) Spawn(sys.SpawnSpec) sys.Addr      { panic("sim: Spawn not implemented") }
func (c *ctx) Kill(sys.Addr)                     { panic("sim: Kill not implemented") }
func (c *ctx) Exit(int)                          { panic("sim: Exit not implemented") }
func (c *ctx) CreateVolume(string)               { panic("sim: CreateVolume not implemented") }
func (c *ctx) DeleteVolume(string)               { panic("sim: DeleteVolume not implemented") }
func (c *ctx) Note(event, object, detail string) { panic("sim: Note not implemented") }

// view is the read-only sys.View that StateString, AppendDigest and Inspect
// get. State is read after the turn's effects are applied, so there is
// nothing pending.
type view struct {
	sim  *Sim
	self sys.Addr
}

func (v view) Self() sys.Addr { return v.self }
func (v view) Now() Time      { return v.sim.nodeNow(v.self) }

func (v view) Volume(mount string) sys.VolumeReader {
	if mount != dataMount {
		panic(fmt.Sprintf("sim: %s has no mount %q", v.self, mount))
	}
	return storeReader{v.sim.node(v.self).storage}
}

// storeReader hides the write methods of a Store.
type storeReader struct{ st Store }

func (r storeReader) Get(key string) ([]byte, bool) { return r.st.Get(key) }
func (r storeReader) Keys() []string                { return r.st.Keys() }
