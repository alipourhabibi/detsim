package sim

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/alipourhabibi/detsim/sys"
)

// segment is the pattern of one name segment, used for machine names.
var segment = regexp.MustCompile(`^[a-z0-9._-]+$`)

const maxSegment = 64

// checkSegment says why name is not a valid name segment, or nil.
func checkSegment(name string) error {
	if len(name) > maxSegment {
		return fmt.Errorf("%q is longer than %d bytes", name, maxSegment)
	}
	if !segment.MatchString(name) {
		return fmt.Errorf("%q does not match %s", name, segment)
	}
	return nil
}

// AddrOf strips the incarnation from an identity: n0@2/x#1 is n0/x#1.
func AddrOf(identity string) sys.Addr {
	machine, rest, _ := strings.Cut(identity, "/")
	if i := strings.IndexByte(machine, '@'); i >= 0 {
		machine = machine[:i]
	}
	if rest == "" {
		return sys.Addr(machine)
	}
	return sys.Addr(machine + "/" + rest)
}
