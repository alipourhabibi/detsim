package lockserver

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/hunt"
	"github.com/alipourhabibi/detsim/protocol/lockserver"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
)

// Addr is the machine of protocol node id: n0 is the server, n1 and up are
// clients. The protocol counts nodes, the kernel names them.
func Addr(id int) sys.Addr {
	return sys.Addr("n" + strconv.Itoa(id))
}

// ID reads back what Addr wrote.
func ID(a sys.Addr) int {
	id, err := strconv.Atoi(strings.TrimPrefix(string(a), "n"))
	if err != nil || !strings.HasPrefix(string(a), "n") {
		panic(fmt.Sprintf("lockserver: %q is no lockserver node", a))
	}
	return id
}

// injector reaches through the Turn to the Ctx that is live right now.
type injector struct {
	turn *sys.Turn
}

func (i injector) Buggify(site string) bool {
	return i.turn.Ctx().Buggify(site)
}

const (
	opAcquire = "acquire"
	opRelease = "release"
)

type transport struct {
	turn *sys.Turn
}

func (t *transport) Send(to int, msg lockserver.Msg) {
	t.turn.Ctx().Send(Addr(to), lockserver.Encode(msg))
}

type storage struct {
	turn *sys.Turn
}

func (s *storage) Get(key string) ([]byte, bool) {
	return s.turn.Ctx().Volume("data").Get(key)
}

func (s *storage) Put(key string, value []byte) {
	s.turn.Ctx().Volume("data").Put(key, value)
}

func (s *storage) Sync() {
	s.turn.Ctx().Volume("data").Sync()
}

type timers struct {
	turn *sys.Turn
	work sys.Rand // the workload stream
}

func (t *timers) SetTimer(name string, afterMs int64) {
	// Move each retry by up to half its wait, so requests do not arrive on a
	// fixed beat. The lease stays exact: that is the protocol, not the load.
	if name == "retry" {
		afterMs += t.work.Int64N(afterMs/2 + 1)
	}
	t.turn.Ctx().SetTimer(name, sim.Duration(afterMs)*sim.Millisecond)
}

func (t *timers) CancelTimer(name string) {
	t.turn.Ctx().CancelTimer(name)
}

type ServerDriver struct {
	node *lockserver.Server
	turn *sys.Turn
}

func (d *ServerDriver) AppendDigest(_ sys.View, b []byte) []byte {
	b = append(b, 's')
	return binary.LittleEndian.AppendUint64(b, uint64(int64(d.node.LastGranted)))
}

func (d *ServerDriver) StateString(sys.View) string {
	return fmt.Sprintf("granted=%d", d.node.LastGranted)
}

func (d *ClientDriver) AppendDigest(_ sys.View, b []byte) []byte {
	var holding byte
	if d.node.Holding {
		holding = 1
	}
	b = append(b, 'c', holding)
	return binary.LittleEndian.AppendUint64(b, d.node.Attempt())
}

func (d *ClientDriver) StateString(sys.View) string {
	if d.node.Holding {
		return "HOLDING attempt=" + lockserver.AttemptString(d.node.Attempt())
	}
	return "waiting attempt=" + lockserver.AttemptString(d.node.Attempt())
}

func (d *ServerDriver) Node() *lockserver.Server {
	return d.node
}

func (d *ServerDriver) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (d *ServerDriver) OnStart(ctx sys.Ctx) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()
	d.node.Start()
}

func (d *ServerDriver) OnTimer(ctx sys.Ctx, name string) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()
	// the server has no timers
}

func (d *ServerDriver) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	msg, err := lockserver.Decode(data)
	if err != nil {
		panic(err)
	}
	switch m := msg.(type) {
	case lockserver.Acquire:
		d.node.OnAcquire(ID(from), m)
	case lockserver.Release:
		d.node.OnRelease(ID(from), m)
	default:
		panic(fmt.Sprintf("lockserver: server got %T", msg))
	}
}

type ClientDriver struct {
	node    *lockserver.Client
	turn    *sys.Turn
	history *hunt.History
	sim     *sim.Sim // history uses sim time, not the node clock, which can be skewed
}

func (d *ClientDriver) Node() *lockserver.Client {
	return d.node
}

func (d *ClientDriver) OnChildExit(sys.Ctx, sys.Addr, sys.Exit) {}

func (d *ClientDriver) OnStart(ctx sys.Ctx) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	d.node.Start()
	d.history.Invoke(d.sim.Now(), Addr(d.node.Id), opAcquire, d.node.Attempt())
}

func (d *ClientDriver) OnTimer(ctx sys.Ctx, name string) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	prev := d.node.Attempt()

	d.node.OnTimer(name)

	switch name {
	case "retry":
		// The protocol gave up on prev and sent a new one.
		d.history.Abandon(Addr(d.node.Id), prev)
		d.history.Invoke(d.sim.Now(), Addr(d.node.Id), opAcquire, d.node.Attempt())

	case "lease":
		// The lease ran out. The protocol sent a Release and schedule retry.
		// No reply is coming, so it is Unknown from the moment it is sent.
		d.history.Invoke(d.sim.Now(), Addr(d.node.Id), opRelease, prev)

		// The protocol ignores answers to old attempts, in OnGranted. This does the
		// same, so both agree on which answers count.
		d.history.Abandon(Addr(d.node.Id), prev)
	}
}

func (d *ClientDriver) OnMessage(ctx sys.Ctx, from sys.Addr, data []byte) {
	d.turn.Enter(ctx)
	defer d.turn.Leave()

	msg, err := lockserver.Decode(data)
	if err != nil {
		panic(err)
	}
	m, ok := msg.(lockserver.Granted)
	if !ok {
		panic(fmt.Sprintf("lockserver: client got %T", msg))
	}

	d.history.Complete(d.sim.Now(), Addr(d.node.Id), m.Attempt)

	d.node.OnGranted(m)
}

type Cluster struct {
	Sim     *sim.Sim
	Server  sys.Addr
	Clients []sys.Addr

	server  *ServerDriver
	clients map[sys.Addr]*ClientDriver

	history *hunt.History

	leaseMs int64 // needed by CheckHistory to tell a leak from a truncated run
}

// Holders returns every client currently inside the critical section.
//
// This is the safety invariant of a lock service: the list never has more than
// one entry. If it does, mutual exclusion is broken, and whatever the lock was
// protecting has two writers.
func (c *Cluster) Holders() []sys.Addr {
	var out []sys.Addr
	for _, id := range c.Clients { // sorted list, not a map: order must be stable
		// a crashed client's driver is kept until restart, but nobody is
		// inside the critical section on a dead node, or one not booted yet
		if c.Sim.Program(id) == nil {
			continue
		}
		d := c.clients[id]
		if d != nil && d.node.Holding {
			out = append(out, id)
		}
	}
	return out
}

// ServerOwner reads the durable owner record straight from the server's disk.
func (c *Cluster) ServerOwner() int {
	v, ok := c.Sim.Volume(string(c.Server)).Get("lock.owner")
	if !ok {
		return lockserver.NoHolder
	}
	return int(int64(binary.LittleEndian.Uint64(v)))
}

// Images the cluster's Loader knows. A client's args are its id.
const (
	ImageServer = "lock-server"
	ImageClient = "lock-client"
)

// Build makes a cluster: machine n0 is the server, n1 and up are clients.
// Nothing is submitted yet: Setup is the world, for a hunt.Plan, and Start
// submits it as it is. cfg.Loader is replaced.
func Build(cfg sim.Config, clientCount int, retryMs, holdMs int64) *Cluster {
	const serverID = 0

	var clientIDs []sys.Addr
	for i := 1; i <= clientCount; i++ {
		clientIDs = append(clientIDs, Addr(i))
	}

	c := &Cluster{
		Server:  Addr(serverID),
		Clients: clientIDs,
		clients: map[sys.Addr]*ClientDriver{},
		history: hunt.NewHistory(),
		leaseMs: holdMs,
	}

	serverFactory := func([]byte) sys.Program {
		turn := &sys.Turn{}
		d := &ServerDriver{
			node: lockserver.NewServer(serverID, &transport{turn}, &storage{turn}, &injector{turn}),
			turn: turn,
		}
		c.server = d
		return d
	}

	clientFactory := func(args []byte) sys.Program {
		id, err := strconv.Atoi(string(args))
		if err != nil {
			panic(fmt.Sprintf("lockserver: client args %q are no id", args))
		}
		turn := &sys.Turn{}
		d := &ClientDriver{
			node: lockserver.NewClient(id, serverID, retryMs, holdMs,
				&transport{turn}, &timers{turn, c.Sim.Workload()}, &storage{turn}, &injector{turn}),
			turn:    turn,
			history: c.history,
			sim:     c.Sim,
		}
		c.clients[Addr(id)] = d
		return d
	}

	// the history watches for crashes, which end a client's open operations
	cfg.Observers = append(slices.Clone(cfg.Observers), c.history)

	cfg.Loader = sim.Programs{ImageServer: serverFactory, ImageClient: clientFactory}
	c.Sim = sim.New(cfg)

	c.Sim.AddInvariant(c.checkMutualExclusion)

	return c
}

// Setup boots the server and clientCount clients, at time 0. Each machine has
// a volume named like it, mounted as "data".
func Setup(clientCount int) []sim.Input {
	var out []sim.Input
	boot := func(id int, image string, args []byte) {
		name := string(Addr(id))
		out = append(out, sim.VolumeCreate{Name: name},
			sim.Boot{Name: Addr(id), Image: image, Args: args, Mounts: map[string]string{"data": name}})
	}
	boot(0, ImageServer, nil)
	for i := 1; i <= clientCount; i++ {
		boot(i, ImageClient, []byte(strconv.Itoa(i)))
	}
	return out
}

// Start submits Setup with no faults, for a test. The links are the default.
func (c *Cluster) Start() {
	for _, in := range Setup(len(c.Clients)) {
		c.Sim.Submit(0, in)
	}
}

// History is what the clients saw.
func (c *Cluster) History() *hunt.History {
	return c.history
}

func (c *Cluster) checkMutualExclusion(*sim.Sim) error {
	h := c.Holders()
	if len(h) <= 1 {
		return nil
	}
	return fmt.Errorf("clients %v are all inside the critical section, "+
		"durable owner record says %d", h, c.ServerOwner())
}

func (c *Cluster) CheckHistory() error {
	now := c.Sim.Now()
	spans := c.history.Spans(opAcquire, opRelease, now)

	if a, b, found := hunt.Overlapping(spans); found {
		return fmt.Errorf("client %s held the lock from t=%d (op%d) while "+
			"client %s was granted it at t=%d (op%d)",
			a.Client, a.From, a.Op.ID, b.Client, b.From, b.Op.ID)
	}

	// A grant is a leak only if the client had time to release and did not
	cutoff := now.Add(-sim.Duration(c.leaseMs) * sim.Millisecond)

	for _, s := range hunt.Unclosed(spans) {
		if s.From > cutoff {
			continue // OK as still within its lease when the run ended
		}
		// a paused client can't release, its lease timer is held back
		// with it. Crashed ones are closed by the crash already.
		if c.Sim.Status(s.Client) == sim.Healthy {
			return fmt.Errorf("client %s was granted the lock at t=%d (op%d) "+
				"and never gave it back", s.Client, s.From, s.Op.ID)
		}
	}
	return nil
}

// CheckLiveness clears every fault, gives the cluster time, and asks whether
// the lock service still works.
func (c *Cluster) CheckLiveness(budget sim.Duration) error {
	before := c.Sim.Now()

	if err := hunt.RunHealed(c.Sim, budget); err != nil {
		return err
	}

	// Was the lock granted to anyone after healing?
	for _, op := range c.history.Ops() {
		if op.Kind == opAcquire && op.Outcome == hunt.Ok && op.Returned > before {
			return nil
		}
	}

	return fmt.Errorf("no client was granted the lock in the %d after healing; "+
		"the service is stuck", budget)
}
