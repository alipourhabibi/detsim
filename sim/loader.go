package sim

import (
	"fmt"

	"github.com/alipourhabibi/detsim/sys"
)

// Loader builds the program a process runs. The kernel calls it for every
// boot and restart, so a process always starts from a fresh program with no
// memory. Load must be deterministic. An error means the process can't start.
type Loader interface {
	Load(image string, args []byte) (sys.Program, error)
}

// Programs is the built-in Loader: a map of Go factories by image name.
type Programs map[string]func(args []byte) sys.Program

func (p Programs) Load(image string, args []byte) (sys.Program, error) {
	f, ok := p[image]
	if !ok {
		return nil, fmt.Errorf("no such image: %s", image)
	}
	return f(args), nil
}
