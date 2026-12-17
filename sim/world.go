package sim

import (
	"fmt"
	"maps"
	"slices"

	"github.com/alipourhabibi/detsim/sys"
)

// World is the state of the world as plain data, for invariants, tests and a
// view. Nothing in it points into the kernel.
type World struct {
	Machines  []MachineInfo // boot order
	Processes []ProcessInfo // pid order
	Volumes   []VolumeInfo  // name order
	Links     []LinkInfo    // each ordered pair of machines, then the outside's
	Rules     []RuleInfo    // id order
}

type MachineInfo struct {
	Name        sys.Addr
	Image       string
	Status      Status
	Incarnation uint64
	Labels      map[string]string
	Skew        Duration
}

type ProcessInfo struct {
	Pid      uint64
	Addr     sys.Addr
	Identity string
	Parent   sys.Addr // empty for a machine's root
	Image    string
	Mounts   map[string]string // mount name to volume name
}

type VolumeInfo struct {
	Name     string
	Attached sys.Addr // the process that has it, or empty
	Cache    sys.Addr // the machine whose page cache holds unsynced writes, or empty
}

type LinkInfo struct {
	From, To sys.Addr
	Config   LinkConfig // with the faults laid over it
}

type RuleInfo struct {
	ID       RuleID
	Kind     string     // partition, isolate or block
	From, To []sys.Addr // sorted; isolate has only From
}

// World returns the world now.
func (s *Sim) World() World {
	var w World
	for _, name := range s.order {
		m := s.machines[name]
		w.Machines = append(w.Machines, MachineInfo{
			Name: name, Image: m.boot.Image, Status: m.status, Incarnation: m.incarnation,
			Labels: maps.Clone(m.boot.Labels), Skew: m.boot.Skew,
		})
	}
	for _, p := range s.live() {
		info := ProcessInfo{Pid: p.pid, Addr: p.addr, Identity: p.ident, Image: p.image, Mounts: map[string]string{}}
		if p.parent != nil {
			info.Parent = p.parent.addr
		}
		for mount, v := range p.mounts {
			info.Mounts[mount] = v.name
		}
		w.Processes = append(w.Processes, info)
	}
	for _, name := range slices.Sorted(maps.Keys(s.volumes)) {
		v := s.volumes[name]
		info := VolumeInfo{Name: name, Cache: v.cache}
		if v.owner != nil {
			info.Attached = v.owner.addr
		}
		w.Volumes = append(w.Volumes, info)
	}
	link := func(a, b sys.Addr) {
		w.Links = append(w.Links, LinkInfo{From: a, To: b, Config: s.network.config(a, b)})
	}
	for _, a := range s.order {
		for _, b := range s.order {
			if a != b {
				link(a, b)
			}
		}
	}
	for _, m := range s.order {
		link(sys.Outside, m)
		link(m, sys.Outside)
	}
	for _, r := range s.network.rules {
		info := RuleInfo{ID: r.id, Kind: r.kind}
		if r.any != "" {
			info.From = []sys.Addr{r.any}
		} else {
			info.From = slices.Sorted(maps.Keys(r.from))
			info.To = slices.Sorted(maps.Keys(r.to))
		}
		w.Rules = append(w.Rules, info)
	}
	return w
}

// Inspect asks a live process's program what is inside it, through a
// read-only View. It emits no record and changes nothing. nil if the process
// is not live or has no Inspect. A panic in it is one panel saying so.
func (s *Sim) Inspect(a sys.Addr) (panels []sys.Panel) {
	p := s.byAddr[a]
	if p == nil {
		return nil
	}
	in, ok := p.prog.(sys.Inspector)
	if !ok {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			panels = []sys.Panel{{Title: "inspect failed", Kind: "log", Rows: [][]string{{fmt.Sprint(r)}}}}
		}
	}()
	return in.Inspect(view{s, p})
}
