package sim

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/alipourhabibi/detsim/sys"
)

// ctx is one turn in the simulation, during which a program acts as one
// process. It implements sys.Ctx.
type ctx struct {
	sim *Sim
	p   *proc
	out *Effects
	gen uint64 // sim.events at creation; it guards the program from use after callback

	// pending holds this turn's writes by mount, so a read sees them. A nil
	// value is a delete.
	pending map[string]map[string][]byte

	done bool // true after the callback that got this ctx returns

	crash         bool     // CrashMachine was called, crash the machine after the drain
	crashDowntime Duration // how long it stays down, 0 for good

	exit     bool // Exit was called, end the process after the drain
	exitCode int
}

var _ sys.Ctx = (*ctx)(nil)

// check panics on a Ctx used after its callback returned. The panic names
// the owner, so it is the owner's fault whoever called.
func (c *ctx) check() {
	if c.done || c.gen != c.sim.events {
		panic(staleCtx{c.p.pid})
	}
}

// staleCtx stops a callback that used a stale Ctx. pid is the Ctx's owner.
type staleCtx struct{ pid uint64 }

func (s staleCtx) String() string { return "Ctx used outside the callback it was passed to" }

// --- reads: answered now ---

func (c *ctx) Self() sys.Addr {
	c.check()
	return c.p.addr // the address, not the identity.
}

// skew-aware; not sim.now directly
func (c *ctx) Now() Time {
	c.check()
	return c.p.m.clock.now(c.sim.now)
}

// Rand is this process's stream.
func (c *ctx) Rand() sys.Rand {
	c.check()
	return c.p.rand
}

// Volume gives the volume mounted at mount. A mount the process doesn't have
// is a program fault.
func (c *ctx) Volume(mount string) sys.Volume {
	c.check()
	v, ok := c.p.mounts[mount]
	if !ok {
		panic(fmt.Sprintf("sim: %s has no mount %q", c.p.addr, mount))
	}
	return ctxVolume{c, mount, v}
}

// ctxVolume is a process's view of one mount during one turn.
type ctxVolume struct {
	c     *ctx
	mount string
	v     *volume
}

func (v ctxVolume) pending() map[string][]byte {
	if v.c.pending == nil {
		v.c.pending = map[string]map[string][]byte{}
	}
	m := v.c.pending[v.mount]
	if m == nil {
		m = map[string][]byte{}
		v.c.pending[v.mount] = m
	}
	return m
}

// Get reads the volume, including writes made earlier in this turn. Other
// processes see those writes only after the turn ends.
func (v ctxVolume) Get(key string) ([]byte, bool) {
	c := v.c
	c.check()
	if b, ok := c.pending[v.mount][key]; ok {
		if b == nil {
			return nil, false // deleted in this turn
		}
		return bytes.Clone(b), true
	}
	return v.v.store.Get(key)
}

// Keys lists the volume's keys, including this turn's writes. Sorted.
func (v ctxVolume) Keys() []string {
	c := v.c
	c.check()

	set := map[string]struct{}{}
	for _, k := range v.v.store.Keys() {
		set[k] = struct{}{}
	}
	for k, b := range c.pending[v.mount] {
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
	v.pending()[key] = b
	c.out.buf = append(c.out.buf, Effect{Kind: EfPut, Name: v.mount, Key: key, Value: b})
}

func (v ctxVolume) Delete(key string) {
	c := v.c
	c.check()
	v.pending()[key] = nil
	c.out.buf = append(c.out.buf, Effect{Kind: EfDelete, Name: v.mount, Key: key})
}

func (v ctxVolume) Sync() {
	v.c.check()
	v.c.out.buf = append(v.c.out.buf, Effect{Kind: EfSync, Name: v.mount})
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

// CreateVolume makes a volume when the turn ends, or does nothing if it
// exists. A bad name is a program fault.
func (c *ctx) CreateVolume(name string) {
	c.check()
	if err := checkSegment(name); err != nil {
		panic(fmt.Sprintf("sim: CreateVolume: %v", err))
	}
	c.out.buf = append(c.out.buf, Effect{Kind: EfCreateVolume, Name: name})
}

// DeleteVolume deletes a volume when the turn ends. It is refused while the
// volume is attached.
func (c *ctx) DeleteVolume(name string) {
	c.check()
	if err := checkSegment(name); err != nil {
		panic(fmt.Sprintf("sim: DeleteVolume: %v", err))
	}
	c.out.buf = append(c.out.buf, Effect{Kind: EfDeleteVolume, Name: name})
}

// Spawn starts a child on this machine when the turn ends. Its name is known
// at once: it depends only on this process's own counters.
func (c *ctx) Spawn(spec sys.SpawnSpec) sys.Addr {
	c.check()
	name := spec.Name
	if name == "" {
		name = spec.Image
	}
	if err := checkSegment(name); err != nil {
		panic(fmt.Sprintf("sim: Spawn: %v", err))
	}
	for mount, vol := range spec.Mounts {
		if checkSegment(mount) != nil || checkSegment(vol) != nil {
			panic(fmt.Sprintf("sim: Spawn: bad mount %q:%q", mount, vol))
		}
	}
	c.p.spawns[name]++
	child := sys.Addr(fmt.Sprintf("%s/%s#%d", c.p.addr, name, c.p.spawns[name]))
	spec.Args = bytes.Clone(spec.Args)
	spec.Mounts = mountsOf(spec.Mounts)
	c.out.buf = append(c.out.buf, Effect{Kind: EfSpawn, To: child, Spec: spec})
	return child
}

// Kill ends a descendant and its subtree when the turn ends. Anything else is
// a program fault.
func (c *ctx) Kill(child sys.Addr) {
	c.check()
	if !strings.HasPrefix(string(child), string(c.p.addr)+"/") {
		panic(fmt.Sprintf("sim: %s killed %s, which is not its descendant", c.p.addr, child))
	}
	c.out.buf = append(c.out.buf, Effect{Kind: EfKill, To: child})
}

// Exit ends this process and its subtree. The callback stops here; the
// effects before it are applied, then the exit.
func (c *ctx) Exit(code int) {
	c.check()
	c.exit, c.exitCode = true, code
	panic(exitHere{})
}

// exitHere stops the callback for Exit. It is no error.
type exitHere struct{}

// Note shows what happens inside a program. It is a record at once, not an
// effect, so a note made just before a fault still shows, and it is outside
// the hash, so adding one never changes a run.
func (c *ctx) Note(event, object, detail string) {
	c.check()
	c.sim.emit(Record{Kind: RecNote, Proc: c.p.ident, Name: event, Object: object, Detail: detail})
}

// view is the read-only sys.View that StateString, AppendDigest and Inspect
// get. State is read after the turn's effects are applied, so there is
// nothing pending.
type view struct {
	sim *Sim
	p   *proc
}

func (v view) Self() sys.Addr { return v.p.addr }
func (v view) Now() Time      { return v.p.m.clock.now(v.sim.now) }

func (v view) Volume(mount string) sys.VolumeReader {
	vol, ok := v.p.mounts[mount]
	if !ok {
		panic(fmt.Sprintf("sim: %s has no mount %q", v.p.addr, mount))
	}
	return storeReader{vol.store}
}

// storeReader hides the write methods of a Store.
type storeReader struct{ st Store }

func (r storeReader) Get(key string) ([]byte, bool) { return r.st.Get(key) }
func (r storeReader) Keys() []string                { return r.st.Keys() }
