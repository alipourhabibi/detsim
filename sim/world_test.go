package sim

import (
	"reflect"
	"slices"
	"testing"

	"github.com/alipourhabibi/detsim/sys"
)

// noisy is chatty that notes everything and can show itself.
type noisy struct {
	chatty
	notes bool
	seen  *int
}

func (n noisy) OnMessage(c sys.Ctx, from sys.Addr, data []byte) {
	if n.notes {
		c.Note("got", string(data), "from "+string(from))
	}
	n.chatty.OnMessage(c, from, data)
}

func (n noisy) OnTimer(c sys.Ctx, name string) {
	if n.notes {
		c.Note("tick", name, "")
	}
	n.chatty.OnTimer(c, name)
}

func (n noisy) Inspect(v sys.View) []sys.Panel {
	*n.seen++
	if *n.seen%7 == 0 {
		panic("inspect broke")
	}
	keys := v.Volume("data").Keys()
	return []sys.Panel{{Title: "keys", Kind: "kv", Rows: [][]string{keys}}}
}

func noisySim(notes bool, seen *int) *Sim {
	cfg := testConfig(2)
	cfg.HashState = true
	cfg.net = &LinkConfig{Delay: DelaySpec{Kind: DelayUniform, Base: 1, Spread: 5}, LossPPM: 100_000}
	return treeSim(cfg, Programs{
		"a": func([]byte) sys.Program { return noisy{chatty{peer: "b"}, notes, seen} },
		"b": func([]byte) sys.Program { return noisy{chatty{peer: "a"}, notes, seen} },
	}, "a", "b")
}

// Adding Note calls doesn't change the run hash.
func TestNoteDoesNotChangeHash(t *testing.T) {
	var seen int
	quiet, loud := noisySim(false, &seen), noisySim(true, &seen)
	run(t, quiet, 300)
	run(t, loud, 300)
	if quiet.Hash() != loud.Hash() {
		t.Fatalf("hash %x without notes, %x with", quiet.Hash(), loud.Hash())
	}
	notes := kinds(loud, RecNote)
	if len(notes) == 0 || notes[0].Name != "tick" || notes[0].Proc == "" {
		t.Fatalf("notes %+v", notes)
	}
}

// Inspecting every process after every step doesn't change the run, and a
// panic in Inspect is a panel, not a stopped run.
func TestInspectDoesNotChangeTheRun(t *testing.T) {
	var seen int
	plain, looked := noisySim(false, &seen), noisySim(false, &seen)
	run(t, plain, 300)
	failed := 0
	for looked.Now() < 300 {
		if err := looked.Step(1); err != nil {
			t.Fatal(err)
		}
		for _, p := range looked.World().Processes {
			panels := looked.Inspect(p.Addr)
			if len(panels) != 1 {
				t.Fatalf("Inspect(%s) gave %d panels", p.Addr, len(panels))
			}
			if panels[0].Title == "inspect failed" {
				if panels[0].Rows[0][0] != "inspect broke" {
					t.Fatalf("failed panel %+v", panels[0])
				}
				failed++
			}
		}
	}
	run(t, looked, 300)
	if plain.Hash() != looked.Hash() || plain.EventCount() != looked.EventCount() {
		t.Fatal("inspecting changed the run")
	}
	if failed == 0 {
		t.Fatal("no Inspect panicked; the test proves nothing about panics")
	}
	if looked.Inspect("nobody") != nil {
		t.Fatal("Inspect of no process gave panels")
	}
}

// World lists the machines, the process tree, the volumes with their
// mounts, the links and the rules, in a stable order.
func TestWorldOrder(t *testing.T) {
	s := treeSim(testConfig(1), Programs{
		"zz": func([]byte) sys.Program {
			return script{start: func(c sys.Ctx) {
				c.Spawn(sys.SpawnSpec{Image: "kid", Mounts: map[string]string{"scratch": "extra"}})
			}}
		},
		"aa":  func([]byte) sys.Program { return script{} },
		"kid": func([]byte) sys.Program { return script{} },
	}, "zz", "aa")
	s.Submit(0, VolumeCreate{Name: "extra"})
	s.Submit(5, Partition{A: []sys.Addr{"zz"}, B: []sys.Addr{"aa"}})
	s.Submit(5, Isolate{Machine: "aa"})
	run(t, s, 10)
	w := s.World()

	var machines []sys.Addr
	for _, m := range w.Machines {
		machines = append(machines, m.Name)
	}
	if !slices.Equal(machines, []sys.Addr{"zz", "aa"}) {
		t.Errorf("machines %v, want boot order zz aa", machines)
	}
	want := []ProcessInfo{
		{Pid: 1, Addr: "zz", Identity: "zz@1", Image: "zz", Mounts: map[string]string{"data": "zz"}},
		{Pid: 2, Addr: "aa", Identity: "aa@1", Image: "aa", Mounts: map[string]string{"data": "aa"}},
		{Pid: 3, Addr: "zz/kid#1", Identity: "zz@1/kid#1", Parent: "zz", Image: "kid", Mounts: map[string]string{"scratch": "extra"}},
	}
	if !reflect.DeepEqual(w.Processes, want) {
		t.Errorf("processes\n%+v\nwant\n%+v", w.Processes, want)
	}
	wantVols := []VolumeInfo{{Name: "aa", Attached: "aa"}, {Name: "extra", Attached: "zz/kid#1"}, {Name: "zz", Attached: "zz"}}
	if !reflect.DeepEqual(w.Volumes, wantVols) {
		t.Errorf("volumes %+v, want %+v", w.Volumes, wantVols)
	}
	var links []string
	for _, l := range w.Links {
		links = append(links, string(l.From)+">"+string(l.To))
	}
	if !slices.Equal(links, []string{"zz>aa", "aa>zz", "@outside>zz", "zz>@outside", "@outside>aa", "aa>@outside"}) {
		t.Errorf("links %v", links)
	}
	if len(w.Rules) != 2 || w.Rules[0].Kind != "partition" || w.Rules[1].ID != 2 || w.Rules[1].Kind != "isolate" {
		t.Errorf("rules %+v", w.Rules)
	}
	if !reflect.DeepEqual(s.World(), w) {
		t.Error("two World calls in a row differ")
	}
}
