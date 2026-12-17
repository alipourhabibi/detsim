package sys_test

import (
	"os/exec"
	"strings"
	"testing"
)

const module = "github.com/alipourhabibi/detsim"

// deps lists every package pattern depends on, with go list.
func deps(t *testing.T, pattern string) []string {
	t.Helper()
	out, err := exec.Command("go", "list", "-deps", pattern).Output()
	if err != nil {
		t.Skipf("go list: %v", err)
	}
	return strings.Fields(string(out))
}

// sys imports only the standard library.
func TestSysImportsNoDetsim(t *testing.T) {
	for _, p := range deps(t, module+"/sys") {
		if strings.HasPrefix(p, module) && p != module+"/sys" {
			t.Errorf("sys depends on %s", p)
		}
	}
}

// A program imports sys and never sim. Protocols import nothing from the
// kernel at all.
func TestProtocolsDontImportSim(t *testing.T) {
	for _, p := range deps(t, module+"/protocol/...") {
		if p == module+"/sim" {
			t.Errorf("a package under protocol/ depends on sim")
		}
	}
}
