package sim

import (
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

func mount(vol string) map[string]string { return map[string]string{"v": vol} }

func writer(key string, sync bool) func([]byte) sys.Program {
	return func([]byte) sys.Program {
		return script{start: func(c sys.Ctx) {
			c.Volume("v").Put(key, []byte(key))
			if sync {
				c.Volume("v").Sync()
			}
		}}
	}
}

// volSim boots each machine with image like it, and makes the volumes.
func volSim(progs Programs, vols []string, machines ...sys.Addr) *Sim {
	cfg := testConfig(1)
	cfg.Loader = progs
	s := New(cfg.Config)
	s.Submit(0, Link{From: "*", To: "*"})
	for _, v := range vols {
		s.Submit(0, VolumeCreate{Name: v})
	}
	for _, m := range machines {
		s.Submit(0, Boot{Name: m, Image: string(m)})
	}
	return s
}

// A killed process's unsynced writes are there for the next process on the
// same machine: the page cache is the machine's.
func TestKilledProcessWritesKept(t *testing.T) {
	var read string
	s := volSim(Programs{
		"m": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) {
					c.Spawn(sys.SpawnSpec{Image: "w", Mounts: mount("vol")})
					c.SetTimer("kill", 5)
				},
				timer: func(c sys.Ctx, name string) {
					if name == "kill" {
						c.Kill("m/w#1")
						c.SetTimer("again", 1)
						return
					}
					c.Spawn(sys.SpawnSpec{Image: "r", Mounts: mount("vol")})
				},
			}
		},
		"w": writer("k", false),
		"r": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				v, _ := c.Volume("v").Get("k")
				read = string(v)
			}}
		},
	}, []string{"vol"}, "m")
	run(t, s, 20)
	if read != "k" {
		t.Fatalf("the next process read %q, want the killed one's unsynced k", read)
	}
}

// A crash rolls back unsynced writes, also on a volume whose process was
// killed earlier, and keeps the synced ones.
func TestCrashRollsBackDetachedVolume(t *testing.T) {
	s := volSim(Programs{
		"m": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) {
					c.Spawn(sys.SpawnSpec{Image: "a", Mounts: mount("va")})
					c.Spawn(sys.SpawnSpec{Image: "b", Mounts: mount("vb")})
					c.SetTimer("kill", 5)
				},
				timer: func(c sys.Ctx, _ string) { c.Kill("m/a#1") },
			}
		},
		"a": writer("lost", false),
		"b": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Volume("v").Put("kept", []byte("x"))
				c.Volume("v").Sync()
				c.Volume("v").Put("lost", []byte("x"))
			}}
		},
	}, []string{"va", "vb"}, "m")
	s.Submit(10, Crash{Machine: "m"})
	run(t, s, 20)

	if _, ok := s.Volume("va").Get("lost"); ok {
		t.Error("va kept an unsynced write of a killed process through a crash")
	}
	if _, ok := s.Volume("vb").Get("kept"); !ok {
		t.Error("vb lost a synced write")
	}
	if _, ok := s.Volume("vb").Get("lost"); ok {
		t.Error("vb kept an unsynced write through a crash")
	}
	if got := len(kinds(s, RecRollback)); got != 2 {
		t.Errorf("%d rollback records, want one per volume", got)
	}
}

// A volume moves to another machine with its data, and the move flushes the
// unsynced writes, so the old machine's crash can't lose them.
func TestVolumeMovesWithItsData(t *testing.T) {
	var read string
	s := volSim(Programs{
		"a": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) { c.Spawn(sys.SpawnSpec{Image: "w", Mounts: mount("vol")}) }}
		},
		"w": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Volume("v").Put("k", []byte("v1"))
				c.Exit(0)
			}}
		},
		"b": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) { c.SetTimer("t", 5) },
				timer: func(c sys.Ctx, _ string) { c.Spawn(sys.SpawnSpec{Image: "r", Mounts: mount("vol")}) }}
		},
		"r": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				v, _ := c.Volume("v").Get("k")
				read = string(v)
			}}
		},
	}, []string{"vol"}, "a", "b")
	s.Submit(10, Crash{Machine: "a"})
	run(t, s, 20)

	if read != "v1" {
		t.Fatalf("on b the volume reads %q, want v1", read)
	}
	flushes := recs(s).filter(func(r Record) bool { return r.Kind == RecSync && r.Detail == "flush on move" })
	if len(flushes) != 1 || flushes[0].Name != "vol" {
		t.Fatalf("flush records %+v, want one for vol", flushes)
	}
	if v, ok := s.Volume("vol").Get("k"); !ok || string(v) != "v1" {
		t.Fatal("a's crash lost a write the move had flushed")
	}
}

// A spawn that mounts a busy volume gives the spawner StartFailed.
func TestBusyVolumeStartFails(t *testing.T) {
	var got sys.Exit
	s := volSim(Programs{
		"m": func([]byte) sys.Program {
			return script{
				start: func(c sys.Ctx) {
					c.Spawn(sys.SpawnSpec{Image: "x", Mounts: mount("vol")})
					c.Spawn(sys.SpawnSpec{Image: "x", Mounts: mount("vol")})
					c.Spawn(sys.SpawnSpec{Image: "x", Mounts: mount("nope")})
				},
				child: func(_ sys.Ctx, a sys.Addr, e sys.Exit) {
					if a == "m/x#2" {
						got = e
					}
				},
			}
		},
		"x": func([]byte) sys.Program { return script{} },
	}, []string{"vol"}, "m")
	run(t, s, 10)
	if got.Reason != sys.StartFailed || got.Detail != "volume busy: vol" {
		t.Fatalf("second spawn ended %+v, want StartFailed, volume busy: vol", got)
	}
	if droppedOrRefused(s, "no such volume: nope") != 1 {
		t.Fatal("a spawn with a missing volume was not refused")
	}
}

// DeleteVolume of an attached volume is refused, with a record.
func TestDeleteAttachedVolumeRefused(t *testing.T) {
	s := volSim(Programs{
		"m": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.DeleteVolume("m")    // its own
				c.DeleteVolume("gone") // missing
				c.CreateVolume("spare")
				c.DeleteVolume("spare") // free: deleted
			}}
		},
	}, nil)
	bootWithVolume(s, "m", "m")
	run(t, s, 10)
	if droppedOrRefused(s, "volume attached") != 1 || droppedOrRefused(s, "no such volume") != 1 {
		t.Fatalf("refusals: attached %d, missing %d, want 1 and 1",
			droppedOrRefused(s, "volume attached"), droppedOrRefused(s, "no such volume"))
	}
	if s.Volume("spare") != nil || s.Volume("m") == nil {
		t.Fatal("spare should be gone and m kept")
	}
}

// A read in a turn sees that turn's writes. Nobody else sees them until the
// turn ends: the writes are effects.
func TestTurnSeesItsOwnWrites(t *testing.T) {
	var own, outside string
	var s *Sim
	s = volSim(Programs{
		"m": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Volume("data").Put("k", []byte("new"))
				v, _ := c.Volume("data").Get("k")
				own = string(v)
				if v, ok := s.Volume("m").Get("k"); ok {
					outside = string(v)
				}
			}}
		},
	}, nil)
	bootWithVolume(s, "m", "m")
	run(t, s, 10)
	if own != "new" || outside != "" {
		t.Fatalf("the turn read %q and the outside %q during it, want new and nothing", own, outside)
	}
	if v, _ := s.Volume("m").Get("k"); string(v) != "new" {
		t.Fatal("the write is not there after the turn")
	}
}
