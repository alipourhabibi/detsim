// Package sys is what a program sees: the program boundary of detsim.
//
// A program imports sys and never sim. Every value that crosses this boundary
// is plain data, so the same interface can be forwarded across a WASM
// boundary. sys imports only the standard library.
package sys

// Addr is a process's name, such as "server-1/docker#1/shop#2". It stays the
// same when the machine restarts.
type Addr string

// Time is virtual microseconds since the run began.
type Time int64

// Duration is virtual microseconds. Distinct from Time so a duration can never
// be passed where an instant is expected.
type Duration int64

// The unit is fixed: changing it changes every saved run.
const (
	Microsecond Duration = 1
	Millisecond          = 1000 * Microsecond
	Second               = 1000 * Millisecond
)

func (t Time) Add(d Duration) Time { return t + Time(d) }

func (t Time) Sub(u Time) Duration { return Duration(t - u) }

// Outside is the sender of a message that came from an input, not a process.
const Outside Addr = "@outside"

// Program is one running instance of a program. The kernel calls it, one
// callback at a time.
type Program interface {
	// OnStart is the first callback, on first boot and after every restart
	// alike: durable state exists, volatile state doesn't.
	OnStart(ctx Ctx)
	OnMessage(ctx Ctx, from Addr, data []byte)
	OnTimer(ctx Ctx, name string)
	OnChildExit(ctx Ctx, child Addr, exit Exit)
}

// Ctx is one turn of one process. It is valid only inside the callback.
// It is the five primitives, plus notes and fault hooks.
type Ctx interface {
	Self() Addr
	Processes
	Network
	Volumes
	Clock
	Random
	Notes
	Chaos
}

type Processes interface {
	Spawn(spec SpawnSpec) Addr // the child's name, known at once
	Kill(child Addr)           // a descendant only
	Exit(code int)             // ends this process when the turn ends
}

type SpawnSpec struct {
	Image  string // what the Loader loads
	Name   string // name segment; defaults to Image
	Args   []byte
	Mounts map[string]string // mount name to volume name
}

type Network interface {
	// Send copies data, so the caller may reuse its buffer at once.
	Send(to Addr, data []byte)
}

type Volumes interface {
	CreateVolume(name string) // no-op if it exists
	DeleteVolume(name string) // refused while attached
	Volume(mount string) Volume
}

// Volume is a key-value disk. Put and Delete land in the machine's page cache;
// Sync makes them durable.
type Volume interface {
	VolumeReader
	Put(key string, value []byte)
	Delete(key string)
	Sync()
}

type VolumeReader interface {
	Get(key string) ([]byte, bool)
	Keys() []string // sorted
}

type Clock interface {
	Now() Time                            // this machine's clock, which can be skewed
	SetTimer(name string, after Duration) // setting a name again replaces it
	CancelTimer(name string)
}

type Random interface {
	Rand() Rand
}

// Rand is a seeded stream. There are no floats: they can differ between CPUs.
type Rand interface {
	Int64N(n int64) int64
}

type Notes interface {
	Note(event, object, detail string)
}

type Chaos interface {
	Buggify(name string) bool
	CrashMachine(downtime Duration) // power loss right here, in the callback
}

type ExitReason uint8

const (
	Exited      ExitReason = iota // the program called Exit
	Killed                        // its parent or an input killed it
	Faulted                       // it panicked or misused the API
	StartFailed                   // unknown image or a busy volume
)

func (r ExitReason) String() string {
	switch r {
	case Exited:
		return "exited"
	case Killed:
		return "killed"
	case Faulted:
		return "faulted"
	case StartFailed:
		return "start-failed"
	}
	return "unknown"
}

type Exit struct {
	Reason ExitReason
	Code   int
	Detail string
}

// View is a read-only look at one process, for the optional interfaces below.
// They must not change anything.
type View interface {
	Self() Addr
	Now() Time
	Volume(mount string) VolumeReader
}

// Inspector shows what is inside a program, for a person.
type Inspector interface{ Inspect(v View) []Panel }

// StateReporter gives a short snapshot of what a process believes: its role,
// its term, who it thinks the leader is.
type StateReporter interface{ StateString(v View) string }

// StateDigester appends the process's volatile state to b, so two runs with
// the same records but different state still hash differently.
type StateDigester interface {
	AppendDigest(v View, b []byte) []byte
}

type Panel struct {
	Title   string
	Kind    string // "table", "kv", "log", "queue", "tree": a contract with views, not the kernel
	Columns []string
	Rows    [][]string
}

// Turn holds the Ctx for the length of one callback. Code that reaches for a
// Ctx outside a callback panics instead of silently acting on a stale one.
type Turn struct {
	ctx Ctx
}

func (t *Turn) Enter(ctx Ctx) { t.ctx = ctx }

func (t *Turn) Leave() { t.ctx = nil }

func (t *Turn) Ctx() Ctx {
	if t.ctx == nil {
		panic("sys: program acted outside a callback")
	}
	return t.ctx
}
