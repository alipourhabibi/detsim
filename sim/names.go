package sim

import (
	"fmt"
	"regexp"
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
