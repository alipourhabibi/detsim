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

// sim is the kernel: trace and hunt are built on it, never the other way.
func TestSimImportsNoTraceOrHunt(t *testing.T) {
	for _, p := range deps(t, module+"/sim") {
		if p == module+"/trace" || p == module+"/hunt" {
			t.Errorf("sim depends on %s", p)
		}
	}
}

// Only cmd/ may import os, so everything else builds for GOOS=js.
func TestOnlyCmdImportsOS(t *testing.T) {
	out, err := exec.Command("go", "list", "-f", `{{.ImportPath}} {{join .Imports " "}}`, module+"/...").Output()
	if err != nil {
		t.Skipf("go list: %v", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		pkg, imports, _ := strings.Cut(line, " ")
		if strings.HasPrefix(pkg, module+"/cmd/") {
			continue
		}
		for _, imp := range strings.Fields(imports) {
			if imp == "os" {
				t.Errorf("%s imports os", pkg)
			}
		}
	}
}
