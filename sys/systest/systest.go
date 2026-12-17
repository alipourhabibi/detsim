// Package systest has a fake sys.Ctx that records every call, so a program can
// be unit-tested with no kernel.
package systest

import (
	"bytes"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"

	"github.com/alipourhabibi/detsim/sys"
)

// Call is one call a program made. Op is the method in lower case with dashes:
// "send", "set-timer", "cancel-timer", "spawn", "kill", "exit",
// "create-volume", "delete-volume", "note", "crash-machine".
type Call struct {
	Op     string
	To     sys.Addr      // send, kill; spawn: the child's address
	Name   string        // timer, volume or note event
	Data   []byte        // send: a copy of the body
	After  sys.Duration  // set-timer; crash-machine: the downtime
	Code   int           // exit
	Spec   sys.SpawnSpec // spawn
	Object string        // note
	Detail string        // note
}

// Ctx is a fake sys.Ctx. Set the exported fields, hand it to a program, then
// read Calls.
//
// Unlike the kernel, Exit and CrashMachine don't stop the callback: they are
// only recorded.
type Ctx struct {
	Addr    sys.Addr
	Clock   sys.Time
	Seed    uint64
	Buggy   map[string]bool    // the buggify names that are on
	Volumes map[string]*Volume // by mount name; Volume of a missing mount panics

	Calls []Call

	rand   *rand.Rand
	spawns map[string]int
}

var _ sys.Ctx = (*Ctx)(nil)

// New gives a fake for addr with one empty volume mounted as "data".
func New(addr sys.Addr) *Ctx {
	return &Ctx{Addr: addr, Volumes: map[string]*Volume{"data": NewVolume()}}
}

func (c *Ctx) Self() sys.Addr { return c.Addr }
func (c *Ctx) Now() sys.Time  { return c.Clock }

func (c *Ctx) Rand() sys.Rand {
	if c.rand == nil {
		c.rand = rand.New(rand.NewPCG(c.Seed, 0))
	}
	return c.rand
}

func (c *Ctx) Buggify(name string) bool { return c.Buggy[name] }

func (c *Ctx) Send(to sys.Addr, data []byte) {
	c.Calls = append(c.Calls, Call{Op: "send", To: to, Data: bytes.Clone(data)})
}

func (c *Ctx) SetTimer(name string, after sys.Duration) {
	c.Calls = append(c.Calls, Call{Op: "set-timer", Name: name, After: after})
}

func (c *Ctx) CancelTimer(name string) {
	c.Calls = append(c.Calls, Call{Op: "cancel-timer", Name: name})
}

// Spawn names the child as the kernel does: parent/name#n, counted per name.
func (c *Ctx) Spawn(spec sys.SpawnSpec) sys.Addr {
	name := spec.Name
	if name == "" {
		name = spec.Image
	}
	if c.spawns == nil {
		c.spawns = map[string]int{}
	}
	c.spawns[name]++
	child := c.Addr + "/" + sys.Addr(name) + "#" + sys.Addr(strconv.Itoa(c.spawns[name]))
	spec.Args = bytes.Clone(spec.Args)
	spec.Mounts = maps.Clone(spec.Mounts)
	c.Calls = append(c.Calls, Call{Op: "spawn", To: child, Spec: spec})
	return child
}

func (c *Ctx) Kill(child sys.Addr) {
	c.Calls = append(c.Calls, Call{Op: "kill", To: child})
}

func (c *Ctx) Exit(code int) {
	c.Calls = append(c.Calls, Call{Op: "exit", Code: code})
}

func (c *Ctx) CrashMachine(downtime sys.Duration) {
	c.Calls = append(c.Calls, Call{Op: "crash-machine", After: downtime})
}

func (c *Ctx) CreateVolume(name string) {
	c.Calls = append(c.Calls, Call{Op: "create-volume", Name: name})
}

func (c *Ctx) DeleteVolume(name string) {
	c.Calls = append(c.Calls, Call{Op: "delete-volume", Name: name})
}

func (c *Ctx) Note(event, object, detail string) {
	c.Calls = append(c.Calls, Call{Op: "note", Name: event, Object: object, Detail: detail})
}

func (c *Ctx) Volume(mount string) sys.Volume {
	v, ok := c.Volumes[mount]
	if !ok {
		panic("systest: no mount " + strconv.Quote(mount))
	}
	return v
}

// Ops returns the calls with this op, in call order.
func (c *Ctx) Ops(op string) []Call {
	var out []Call
	for _, call := range c.Calls {
		if call.Op == op {
			out = append(out, call)
		}
	}
	return out
}

// View gives a read-only view of the same process, for StateString and the
// other optional interfaces.
func (c *Ctx) View() sys.View { return view{c} }

type view struct{ c *Ctx }

func (v view) Self() sys.Addr                       { return v.c.Addr }
func (v view) Now() sys.Time                        { return v.c.Clock }
func (v view) Volume(mount string) sys.VolumeReader { return v.c.Volume(mount) }

// Volume is an in-memory volume. Data holds every write; Synced holds what a
// crash would keep.
type Volume struct {
	Data   map[string][]byte
	Synced map[string][]byte
}

func NewVolume() *Volume {
	return &Volume{Data: map[string][]byte{}, Synced: map[string][]byte{}}
}

func (v *Volume) Get(key string) ([]byte, bool) {
	b, ok := v.Data[key]
	return bytes.Clone(b), ok
}

func (v *Volume) Keys() []string { return slices.Sorted(maps.Keys(v.Data)) }

func (v *Volume) Put(key string, value []byte) { v.Data[key] = bytes.Clone(value) }

func (v *Volume) Delete(key string) { delete(v.Data, key) }

func (v *Volume) Sync() {
	v.Synced = map[string][]byte{}
	for k, b := range v.Data {
		v.Synced[k] = bytes.Clone(b)
	}
}

// Crash throws away what was not synced, as a power loss does.
func (v *Volume) Crash() {
	v.Data = map[string][]byte{}
	for k, b := range v.Synced {
		v.Data[k] = bytes.Clone(b)
	}
}
