package minidocker_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/alipourhabibi/detsim/examples/minidocker"
	"github.com/alipourhabibi/detsim/sim"
	"github.com/alipourhabibi/detsim/sys"
	"github.com/alipourhabibi/detsim/trace"
)

func procs(s *sim.Sim) []string {
	var out []string
	for _, p := range s.World().Processes {
		out = append(out, p.Identity)
	}
	return out
}

func notes(rec *trace.Recorder, proc, event string) []sim.Record {
	return rec.Filter(func(r sim.Record) bool {
		return r.Kind == sim.RecNote && r.Proc == proc && r.Name == event
	})
}

func runTo(t *testing.T, s *sim.Sim, at sim.Time) {
	t.Helper()
	if err := s.RunUntil(at); err != nil {
		t.Fatal(err)
	}
}

func TestDockerRunsInsideItself(t *testing.T) {
	for seed := uint64(1); seed <= 40; seed++ {
		rec := trace.NewRecorder(trace.KeepAll)
		s := minidocker.Scenario(seed, rec)
		check := func(ok bool, format string, args ...any) {
			t.Helper()
			if !ok {
				t.Fatalf("seed %d: "+format, append([]any{seed}, args...)...)
			}
		}

		// the tree
		runTo(t, s, minidocker.TStopInner-1)
		want := []string{"server-1@1", "server-1@1/inner#1", "server-1@1/inner#1/shop#1"}
		check(slices.Equal(procs(s), want), "processes %v, want %v", procs(s), want)
		panels := s.Inspect("server-1/inner#1")
		check(len(panels) == 1 && len(panels[0].Rows) == 1 && panels[0].Rows[0][1] == "server-1/inner#1/shop#1",
			"inner engine shows %+v", panels)

		// stop on the inner engine ends shop too; the outer engine is told
		runTo(t, s, minidocker.TRunAgain-1)
		check(slices.Equal(procs(s), []string{"server-1@1"}), "after stop: %v", procs(s))
		var died []string
		for _, r := range rec.Filter(func(r sim.Record) bool { return r.Kind == sim.RecExited }) {
			died = append(died, r.Proc)
		}
		check(slices.Equal(died, []string{"server-1@1/inner#1/shop#1", "server-1@1/inner#1"}), "death order %v", died)
		exits := notes(rec, "server-1@1", "exit")
		check(len(exits) == 1 && exits[0].Object == "server-1/inner#1" && strings.HasPrefix(exits[0].Detail, "killed"),
			"outer engine's exit notes %+v", exits)
		check(len(s.Inspect("server-1")[0].Rows) == 0, "outer engine still lists %v", s.Inspect("server-1")[0].Rows)

		// again, then the crash
		runTo(t, s, minidocker.TCrash-1)
		want = []string{"server-1@1", "server-1@1/inner#2", "server-1@1/inner#2/shop#1"}
		check(slices.Equal(procs(s), want), "second run: %v, want %v", procs(s), want)
		runTo(t, s, minidocker.TCrash)
		check(len(procs(s)) == 0, "after the crash: %v", procs(s))
		check(s.Status("server-1") == sim.Crashed, "server-1 is %v", s.Status("server-1"))
		syncedKey, unsyncedKey := minidocker.Keys("server-1/inner#2/shop#1")
		vol := s.Volume("shop.data")
		_, synced := vol.Get(syncedKey)
		_, unsynced := vol.Get(unsyncedKey)
		check(synced && !unsynced, "after the crash: synced key %t, unsynced key %t; want only the synced one", synced, unsynced)

		// the restart
		runTo(t, s, minidocker.TEnd)
		w := s.World()
		check(len(w.Machines) == 1 && w.Machines[0].Incarnation == 2 && w.Machines[0].Status == sim.Healthy,
			"machine %+v, want server-1 up as incarnation 2", w.Machines)
		check(slices.Equal(procs(s), []string{"server-1@2"}), "after the restart: %v", procs(s))
		check(len(s.Inspect(sys.Addr("server-1"))[0].Rows) == 0, "the fresh engine has containers")
		check(len(notes(rec, "server-1@2", "start")) == 1, "the fresh engine did not start")
	}
}

// The same seed is the same run, and a recorder doesn't change it.
func TestScenarioIsDeterministic(t *testing.T) {
	a, b := minidocker.Scenario(7), minidocker.Scenario(7, trace.NewRecorder(trace.KeepAll))
	for _, s := range []*sim.Sim{a, b} {
		if err := s.RunUntil(minidocker.TEnd); err != nil {
			t.Fatal(err)
		}
	}
	if a.Hash() != b.Hash() {
		t.Fatalf("hash %x, then %x", a.Hash(), b.Hash())
	}
}
