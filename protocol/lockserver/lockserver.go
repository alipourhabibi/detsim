// Package lockserver is a small distributed lock service, like the ones people
// build on top of etcd, ZooKeeper or Consul.
//
// One server owns the lock. Clients acquire it, hold it while they do work,
// then release it. Whatever the lock protects, only one client may be inside at
// a time. That is the whole contract, and it is the reason the service exists.
//
// The server keeps the lock owner on disk, because it must survive a power
// loss. There is a bug in how it does that, behind the BuggifySkipSync mark in
// recordOwner. Build with -tags simfaults to turn it on.
package lockserver

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/faults"
)

const NoHolder = -1

const (
	BuggifySkipSync    = "lockserver/skip-sync"
	BuggifyDropRelease = "lockserver/drop-release"
	BuggifyLongRetry   = "lockserver/long-retry"
)

var AllBuggify = []string{
	BuggifySkipSync,
	BuggifyDropRelease,
	BuggifyLongRetry,
}

// Acquire asks for the lock. Fencing is by attempt number: the client bumps it
// on every retry, so a late reply to an old attempt can be recognised and
// thrown away.
type Acquire struct {
	Attempt uint64
}

// Granted is the lease. The client may enter the critical section.
type Granted struct {
	Attempt uint64
}

// Release gives the lock back. Attempt is the one that was granted, so the
// server can tell it from a release of an older grant that arrives late.
type Release struct {
	Attempt uint64
}

// AttemptString prints an attempt as incarnation.count, like 2.5, which is
// easier to read in a trace than the raw incarnation<<32 | count.
func AttemptString(a uint64) string {
	return fmt.Sprintf("%d.%d", a>>32, a&(1<<32-1))
}

func (m Acquire) String() string {
	return "Acquire#" + AttemptString(m.Attempt)
}

func (m Granted) String() string {
	return "Granted#" + AttemptString(m.Attempt)
}

func (m Release) String() string {
	return "Release#" + AttemptString(m.Attempt)
}

// Msg is Acquire, Granted or Release.
type Msg interface {
	String() string
}

// Encode gives a message's wire form. It is the String form, like
// Acquire#2.5, so a trace shows it as it is.
func Encode(m Msg) []byte {
	return []byte(m.String())
}

// Decode reads what Encode wrote.
func Decode(b []byte) (Msg, error) {
	kind, attempt, ok := strings.Cut(string(b), "#")
	if !ok {
		return nil, fmt.Errorf("lockserver: bad message %q", b)
	}
	inc, count, ok := strings.Cut(attempt, ".")
	if !ok {
		return nil, fmt.Errorf("lockserver: bad attempt in %q", b)
	}
	i, err1 := strconv.ParseUint(inc, 10, 32)
	n, err2 := strconv.ParseUint(count, 10, 32)
	if err1 != nil || err2 != nil {
		return nil, fmt.Errorf("lockserver: bad attempt in %q", b)
	}
	a := i<<32 | n
	switch kind {
	case "Acquire":
		return Acquire{Attempt: a}, nil
	case "Granted":
		return Granted{Attempt: a}, nil
	case "Release":
		return Release{Attempt: a}, nil
	}
	return nil, fmt.Errorf("lockserver: unknown message %q", b)
}

type Transport interface {
	Send(to int, msg Msg)
}

// Storage is the write-ahead log for the lock owner.
//
// Put is write(2). It copies bytes into the kernel page cache and returns.
// Nothing is on the platter yet.
//
// Sync is fsync(2). It blocks until the kernel has pushed those bytes to stable
// storage. It costs milliseconds on spinning rust and tens of microseconds on
// an SSD, which is why people are tempted to skip it. Postgres has an fsync
// setting. Redis has appendfsync. MySQL has innodb_flush_log_at_trx_commit.
// Every one of them exists because fsync is the bottleneck, and every one of
// them corrupts your data if you turn it off and lose power.
//
// A process crash is survivable without fsync: the kernel still holds the page
// cache and flushes it later. Power loss, kernel panic and a destroyed VM are
// not. Those are what CrashFault models.
type Storage interface {
	Get(key string) ([]byte, bool)
	Put(key string, value []byte)
	Sync()
}

type Timers interface {
	SetTimer(name string, afterMs int64)
	CancelTimer(name string)
}

const (
	keyOwner       = "lock.owner"         // owner id, then the attempt it was granted
	keyIncarnation = "client.incarnation" // how many times this client started
)

// Server is the lock manager. The owner record is durable state: it is the only
// thing standing between a reboot and two clients in the critical section at
// once, so it lives on disk and never in a field.
type Server struct {
	Id int

	LastGranted int

	transport Transport
	storage   Storage

	faults faults.Injector
}

func NewServer(id int, t Transport, st Storage, f faults.Injector) *Server {
	if f == nil {
		f = faults.NoOp{}
	}
	return &Server{Id: id, transport: t, storage: st, LastGranted: NoHolder, faults: f}
}

func (s *Server) Start() {
	s.LastGranted = NoHolder // soft state, gone on reboot
}

func (s *Server) Owner() int {
	id, _ := s.owner()
	return id
}

// owner reads the owner record: who holds the lock, and for which attempt.
func (s *Server) owner() (int, uint64) {
	v, ok := s.storage.Get(keyOwner)
	if !ok {
		return NoHolder, 0
	}
	if len(v) != 16 {
		panic(fmt.Sprintf("lockserver: owner record is %d bytes, want 16", len(v)))
	}

	id := int(int64(binary.LittleEndian.Uint64(v[:8])))
	if id < NoHolder {
		panic(fmt.Sprintf("lockserver: owner record is %d, which is no client", id))
	}
	return id, binary.LittleEndian.Uint64(v[8:])
}

func (s *Server) recordOwner(id int, attempt uint64) {
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], uint64(int64(id)))
	binary.LittleEndian.PutUint64(buf[8:], attempt)
	s.storage.Put(keyOwner, buf[:])

	s.LastGranted = id

	// Put is write(2). The bytes are in memory, not on the disk. Sync is
	// fsync(2) and it is what makes them safe.
	//
	// This is the window. In a real machine it is about 50 microseconds out of
	// a 5 second run, so a random crash lands in it about once in a hundred
	// thousand tries. The mark below puts the fault in the window instead.
	if faults.Enabled && s.faults.Buggify(BuggifySkipSync) {
		return // acknowledge a write that is not on disk yet
	}

	s.storage.Sync()
}

func (s *Server) OnAcquire(from int, m Acquire) {
	owner := s.Owner()
	if owner != NoHolder && owner != from {
		return // held by someone else. The client backs off and retries.
	}
	s.recordOwner(from, m.Attempt)
	s.transport.Send(from, Granted{Attempt: m.Attempt})
}

func (s *Server) OnRelease(from int, m Release) {
	owner, attempt := s.owner()
	if owner != from || attempt != m.Attempt {
		// Not the owner, or a release of an older grant to the same client
		// that arrived after a newer Acquire. Ignore it, or the lock would
		// be free while the client still holds the newer grant.
		return
	}
	s.recordOwner(NoHolder, 0)
}

// Client acquires the lock, holds it for a fixed lease, releases, and starts
// over.
//
// Every field here is soft state. After a crash the client forgets it ever held
// the lock and starts from scratch. Only the incarnation count is on disk, so
// attempt numbers never repeat across restarts.
type Client struct {
	Id     int
	Server int

	// Holding means this client believes it is inside the critical section.
	// Two clients with Holding true at the same instant is the safety
	// violation the whole service exists to prevent.
	Holding bool

	attempt uint64

	RetryMs int64 // backoff before asking again
	HoldMs  int64 // lease length: how long the client stays inside

	transport Transport
	timers    Timers
	storage   Storage

	faults faults.Injector
}

func (c Client) Attempt() uint64 {
	return c.attempt
}

func NewClient(id, server int, retryMs, holdMs int64, t Transport, tm Timers, st Storage, f faults.Injector) *Client {
	if f == nil {
		f = faults.NoOp{}
	}
	return &Client{
		Id:        id,
		Server:    server,
		RetryMs:   retryMs,
		HoldMs:    holdMs,
		transport: t,
		timers:    tm,
		storage:   st,
		faults:    f,
	}
}

func (c *Client) Start() {
	c.Holding = false

	// Attempts start at incarnation<<32. Without this a restarted client
	// counts from 1 again, and a late Granted#1 from before the crash would
	// match the new Acquire#1.
	var inc uint64
	if v, ok := c.storage.Get(keyIncarnation); ok {
		inc = binary.LittleEndian.Uint64(v)
	}
	inc++
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], inc)
	c.storage.Put(keyIncarnation, buf[:])
	c.storage.Sync() // before any Acquire with the new numbers goes out
	c.attempt = inc << 32

	c.acquire()
}

func (c *Client) acquire() {
	before := c.attempt
	c.attempt++
	if c.attempt <= before {
		panic(fmt.Sprintf("lockserver: attempt went from %d to %d", before, c.attempt))
	}
	c.transport.Send(c.Server, Acquire{Attempt: c.attempt})

	// One slow client. It waits ten times longer before asking again, so its
	// requests land in gaps the others never leave. Not a crash, not a partition,
	// just a node out of step with the rest.
	wait := c.RetryMs
	if faults.Enabled && c.faults.Buggify(BuggifyLongRetry) {
		wait = c.RetryMs * 10
	}
	c.timers.SetTimer("retry", wait)
}

func (c *Client) OnGranted(m Granted) {
	// Fencing check. A Granted for attempt 3 can still be in flight while the
	// client is on attempt 7, and the server may have handed the lock to
	// someone else in between. Accepting the stale reply would put two clients
	// in the critical section without any crash at all.
	if m.Attempt != c.attempt {
		return
	}
	c.Holding = true
	c.timers.CancelTimer("retry")
	c.timers.SetTimer("lease", c.HoldMs)
}

func (c *Client) OnTimer(name string) {
	switch name {
	case "retry":
		c.acquire()
	case "lease":
		// Lease expired. Leave the critical section, release, and queue up
		// another attempt so the workload keeps running.
		c.Holding = false

		// A release with no reply. If it is lost, the lock is stuck until
		// something else takes it back.
		if faults.Enabled && c.faults.Buggify(BuggifyDropRelease) {
			c.timers.SetTimer("retry", c.RetryMs)
			return
		}

		c.transport.Send(c.Server, Release{Attempt: c.attempt})
		c.timers.SetTimer("retry", c.RetryMs)
	}
}
