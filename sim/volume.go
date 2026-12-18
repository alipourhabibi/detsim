package sim

import (
	"fmt"
	"maps"
	"slices"

	"github.com/alipourhabibi/detsim/sys"
)

// volume is a named key-value disk. It lives in the kernel, not in a process:
// a process reaches it only through a mount, and at most one live process has
// it.
type volume struct {
	name  string
	store Store

	// cache is the machine whose page cache holds the unsynced writes, or ""
	// when there are none. A crash of that machine loses them.
	cache sys.Addr

	owner *proc // the live process that has it attached, or nil.
}

// createVolume makes an empty volume, or gives the one that exists.
func (s *Sim) createVolume(name string) *volume {
	v, ok := s.volumes[name]
	if !ok {
		v = &volume{name: name, store: NewMemStore()}
		s.volumes[name] = v
	}
	return v
}

// checkMounts says why mounts can't be attached now, or "".
func (s *Sim) checkMounts(mounts map[string]string) string {
	seen := map[string]bool{}
	for _, mount := range slices.Sorted(maps.Keys(mounts)) {
		name := mounts[mount]
		v, ok := s.volumes[name]
		switch {
		case !ok:
			return "no such volume: " + name
		case v.owner != nil || seen[name]:
			return "volume busy: " + name
		}
		seen[name] = true
	}
	return ""
}

// attach gives p its mounts, in sorted mount order. A volume whose unsynced
// writes are in another machine's page cache is flushed first, as an unmount
// does.
func (s *Sim) attach(p *proc, mounts map[string]string) {
	p.mounts = map[string]*volume{}
	for _, mount := range slices.Sorted(maps.Keys(mounts)) {
		v := s.volumes[mounts[mount]]
		if v.cache != "" && v.cache != p.m.name {
			v.store.Sync()
			v.cache = ""
			s.emit(Record{Kind: RecSync, Name: v.name, Detail: "flush on move"})
		}
		v.owner = p
		p.mounts[mount] = v
	}
}

// detach lets go of p's volumes when it dies. Their unsynced writes stay in
// the page cache of the machine that wrote them.
func (s *Sim) detach(p *proc) {
	for _, v := range p.mounts {
		v.owner = nil
	}
}

// rollback throws away the unsynced writes of every volume whose page cache is
// on machine m, attached or not. One record per volume that lost writes.
func (s *Sim) rollback(m sys.Addr) {
	for _, name := range slices.Sorted(maps.Keys(s.volumes)) {
		v := s.volumes[name]
		if v.cache != m {
			continue
		}
		v.cache = ""
		if lost := v.store.Rollback(); lost > 0 {
			s.emit(Record{Kind: RecRollback, Name: name, Detail: fmt.Sprintf("%d keys lost", lost)})
		}
	}
}

// deleteVolume applies a DeleteVolume of p.
func (s *Sim) deleteVolume(p *proc, name string) {
	v, ok := s.volumes[name]
	switch {
	case !ok:
		s.refuse(p.ident, "delete-volume "+name, "no such volume")
	case v.owner != nil:
		s.refuse(p.ident, "delete-volume "+name, "volume attached")
	default:
		delete(s.volumes, name)
	}
}
