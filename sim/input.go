package sim

import (
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/alipourhabibi/detsim/sys"
)

// Input is a change to the world from outside: setup, a fault or a person's
// click. It is the only way anything outside changes a run. The set is closed:
// only sim defines inputs. Each is a plain struct with a one-line text form,
// and ParseInput(in.String()) gives back an equal input.
type Input interface {
	String() string
	apply(s *Sim)
}

// LoggedInput is one submitted input and its place in the run.
type LoggedInput struct {
	Step uint64 // how many events had run when it was submitted
	At   Time
	In   Input
}

var ErrReplayDiverged = errors.New("sim: replay diverged")

// Submit queues in to apply at time at. It panics if at is in the past, if it
// is called during a step (from a program, an observer or an invariant), or
// after the run failed.
func (s *Sim) Submit(at Time, in Input) {
	switch {
	case s.inStep:
		panic("sim: Submit during a step")
	case s.err != nil:
		panic(fmt.Sprintf("sim: Submit after the run failed: %v", s.err))
	case at < s.now:
		panic(fmt.Sprintf("sim: Submit at %d before now %d", at, s.now))
	case in == nil:
		panic("sim: Submit of a nil input")
	}
	s.log = append(s.log, LoggedInput{Step: s.events, At: at, In: in})
	s.push(Event{At: at, Kind: EvInput, In: in})
}

// Inputs is the log of every input submitted so far, in order.
func (s *Sim) Inputs() []LoggedInput {
	return slices.Clone(s.log)
}

// Replay submits log on a fresh Sim, each entry once exactly Step events have
// run, so a click between two events at one timestamp lands where it did. It
// returns after the last submit; the caller runs the rest.
func (s *Sim) Replay(log []LoggedInput) error {
	if s.events > 0 || len(s.log) > 0 {
		return errors.New("sim: Replay on a Sim that has already run or has inputs")
	}
	for i, e := range log {
		for s.events < e.Step {
			ran, err := s.run()
			if err != nil {
				return err
			}
			if !ran {
				return fmt.Errorf("%w: entry %d wants step %d, the queue ran out at %d",
					ErrReplayDiverged, i, e.Step, s.events)
			}
		}
		if s.events != e.Step || e.At < s.now {
			return fmt.Errorf("%w: entry %d wants step %d at t=%d, the run is at step %d, t=%d",
				ErrReplayDiverged, i, e.Step, e.At, s.events, s.now)
		}
		s.Submit(e.At, e.In)
	}
	return nil
}

// ParseInput reads one line that an Input's String wrote.
func ParseInput(line string) (Input, error) {
	verb, rest, _ := strings.Cut(line, " ")
	parse, ok := parsers[verb]
	if !ok {
		return nil, fmt.Errorf("sim: unknown input %q", line)
	}
	f := &fields{rest: rest}
	in := parse(f)
	if f.err == nil && f.rest != "" {
		f.err = fmt.Errorf("extra text %q", f.rest)
	}
	if f.err != nil {
		return nil, fmt.Errorf("sim: input %q: %w", line, f.err)
	}
	// Write it back out. Anything that does not come back the same was not
	// read right, or is not in its one canonical form.
	if in.String() != line {
		return nil, fmt.Errorf("sim: input %q reads back as %q", line, in.String())
	}
	return in, nil
}

var parsers = map[string]func(*fields) Input{
	"boot": func(f *fields) Input {
		return Boot{Name: f.addr("name"), Image: f.str("image"), Args: f.bytes("args"),
			Mounts: f.kv("mounts"), Labels: f.kv("labels"), Skew: Duration(f.int("skew"))}
	},
	"crash": func(f *fields) Input {
		return Crash{Machine: f.addr("machine"), Downtime: Duration(f.int("downtime"))}
	},
	"restart": func(f *fields) Input { return Restart{Machine: f.addr("machine")} },
	"pause": func(f *fields) Input {
		return Pause{Machine: f.addr("machine"), Duration: Duration(f.int("duration"))}
	},
	"resume": func(f *fields) Input { return Resume{Machine: f.addr("machine")} },
	"kill":   func(f *fields) Input { return Kill{Addr: f.addr("addr")} },
	"send": func(f *fields) Input {
		return Send{To: f.addr("to"), Data: f.bytes("data")}
	},
	"link": func(f *fields) Input {
		l := Link{From: f.str("from"), To: f.str("to")}
		d, err := parseDelay(f.str("delay"))
		f.fail(err)
		l.Config = LinkConfig{Delay: d, LossPPM: uint32(f.int("loss")), DupPPM: uint32(f.int("dup"))}
		l.Config.Reorder = *f.order("order", false)
		return l
	},
	"degrade": func(f *fields) Input {
		return Degrade{From: f.str("from"), To: f.str("to"), Loss: f.ppm("loss"), Dup: f.ppm("dup"),
			Reorder: f.order("order", true)}
	},
	"partition": func(f *fields) Input { return Partition{A: f.addrs("a"), B: f.addrs("b")} },
	"isolate":   func(f *fields) Input { return Isolate{Machine: f.addr("machine")} },
	"block":     func(f *fields) Input { return Block{From: f.addrs("from"), To: f.addrs("to")} },
	"reset":     func(f *fields) Input { return Reset{A: f.addr("a"), B: f.addr("b")} },
	"heal":      func(f *fields) Input { return Heal{Rule: RuleID(f.int("rule"))} },
	"quiesce":   func(*fields) Input { return Quiesce{} },
	"volume-create": func(f *fields) Input {
		return VolumeCreate{Name: f.str("name")}
	},
	"volume-wipe": func(f *fields) Input { return VolumeWipe{Name: f.str("name")} },
	"buggify": func(f *fields) Input {
		return Buggify{Names: f.list("names")}
	},
	"cancel-scheduled": func(*fields) Input { return CancelScheduled{} },
}

// fields reads key=value fields in a fixed order. The first error sticks.
type fields struct {
	rest string
	err  error
}

func (f *fields) fail(err error) {
	if f.err == nil && err != nil {
		f.err = err
	}
}

// next reads the field called key. A value is split from its key at the first
// =, so a selector like from=dc=A reads as dc=A.
func (f *fields) next(key string) string {
	field, rest, _ := strings.Cut(f.rest, " ")
	k, v, ok := strings.Cut(field, "=")
	if !ok || k != key {
		f.fail(fmt.Errorf("want field %s, got %q", key, field))
		return ""
	}
	f.rest = rest
	return v
}

func (f *fields) str(key string) string { return f.next(key) }

func (f *fields) addr(key string) sys.Addr { return sys.Addr(f.next(key)) }

func (f *fields) int(key string) int64 {
	n, err := strconv.ParseInt(f.next(key), 10, 64)
	f.fail(err)
	return n
}

func (f *fields) bytes(key string) []byte {
	v, ok := strings.CutPrefix(f.next(key), "0x")
	if !ok {
		f.fail(fmt.Errorf("%s: bytes need a 0x prefix", key))
	}
	b, err := hex.DecodeString(v)
	f.fail(err)
	if len(b) == 0 {
		return nil
	}
	return b
}

func (f *fields) list(key string) []string {
	v := f.next(key)
	if v == "-" {
		return nil
	}
	return strings.Split(v, ",")
}

func (f *fields) addrs(key string) []sys.Addr {
	var out []sys.Addr
	for _, s := range f.list(key) {
		out = append(out, sys.Addr(s))
	}
	return out
}

func (f *fields) kv(key string) map[string]string {
	items := f.list(key)
	if items == nil {
		return nil
	}
	out := map[string]string{}
	for _, it := range items {
		k, v, ok := strings.Cut(it, ":")
		if !ok {
			f.fail(fmt.Errorf("%s: want k:v, got %q", key, it))
		}
		out[k] = v
	}
	return out
}

func (f *fields) ppm(key string) *uint32 {
	v := f.next(key)
	if v == "-" {
		return nil
	}
	n, err := strconv.ParseUint(v, 10, 32)
	f.fail(err)
	p := uint32(n)
	return &p
}

// order reads fifo or reorder, or - when optional.
func (f *fields) order(key string, optional bool) *bool {
	switch v := f.next(key); {
	case v == "fifo":
		return new(false)
	case v == "reorder":
		return new(true)
	case v == "-" && optional:
		return nil
	default:
		f.fail(fmt.Errorf("%s: want fifo or reorder, got %q", key, v))
		return new(false)
	}
}

// text writes the canonical forms that fields reads.

func hexText(b []byte) string { return "0x" + hex.EncodeToString(b) }

func listText[T ~string](xs []T) string {
	if len(xs) == 0 {
		return "-"
	}
	s := make([]string, len(xs))
	for i, x := range xs {
		s[i] = string(x)
	}
	return strings.Join(s, ",")
}

// kvText writes a map sorted by key, so map order can't reach the text. [D17.2]
func kvText(m map[string]string) string {
	if len(m) == 0 {
		return "-"
	}
	var s []string
	for _, k := range slices.Sorted(maps.Keys(m)) {
		s = append(s, k+":"+m[k])
	}
	return strings.Join(s, ",")
}

func ppmText(p *uint32) string {
	if p == nil {
		return "-"
	}
	return strconv.FormatUint(uint64(*p), 10)
}

func orderText(reorder *bool) string {
	switch {
	case reorder == nil:
		return "-"
	case *reorder:
		return "reorder"
	}
	return "fifo"
}

var (
	labelPart   = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	buggifyName = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)
)

// checkLabels checks that both parts of every label match labelPart.
func checkLabels(m map[string]string) error {
	for k, v := range m {
		if !labelPart.MatchString(k) || !labelPart.MatchString(v) {
			return fmt.Errorf("bad label %s=%s", k, v)
		}
	}
	return nil
}

// Buggify replaces the set of buggify points that are on. hunt submits it
// before any Boot, so OnStart already sees it.
type Buggify struct{ Names []string }

func (b Buggify) String() string { return "buggify names=" + listText(b.Names) }

func (b Buggify) apply(s *Sim) {
	for _, n := range b.Names {
		if !buggifyName.MatchString(n) {
			s.refuse("", "buggify", "bad name "+n)
			return
		}
	}
	clear(s.buggifyOn)
	for _, n := range b.Names {
		s.buggifyOn[n] = true
	}
}

// CancelScheduled drops every input still in the queue that was submitted
// before it. Kernel events stay, such as the restart a crash with downtime
// already scheduled.
//
// Inputs submitted after it stay too, so a caller can submit the cancel and
// then the repairs, as hunt.RunHealed does.
type CancelScheduled struct{}

func (CancelScheduled) String() string { return "cancel-scheduled" }

func (CancelScheduled) apply(s *Sim) {
	var dropped []Event
	kept := s.queue[:0]
	for _, e := range s.queue {
		if e.Kind == EvInput && e.Seq < s.current {
			dropped = append(dropped, e)
			continue
		}
		kept = append(kept, e)
	}
	clear(s.queue[len(kept):])
	s.queue = kept
	s.queue.fix()
	// in pop order, so the records don't depend on the heap's layout
	slices.SortFunc(dropped, func(a, b Event) int { return a.compare(b) })
	for _, e := range dropped {
		s.emit(Record{Kind: RecDropped, Name: "input", Detail: "cancelled", Object: e.In.String()})
	}
}
