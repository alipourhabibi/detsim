# detsim

Deterministic simulator for distributed systems in Go. One seed plus one input
log gives one run, with the same hash natively and under `GOOS=js GOARCH=wasm`.
No dependencies outside the standard library. Do not add any.

## Layers

```
protocol/*   pure protocol logic, own small interfaces (Transport, Storage, Timers)
harness/*    adapters: implement sys.Program, and the protocol's interfaces on sys.Ctx
examples/*   programs written directly on sys (minidocker)
sys          what a program sees: Program, Ctx, Addr, Time. Standard library only
sys/systest  fake sys.Ctx for unit tests with no kernel
sim          the kernel: loop, processes, network, volumes, inputs, records, hash
trace        Recorder observer, dumps, lanes, Mermaid, run diffs
hunt         plans, sweeps, shrinking, corpus, coverage, histories
faults       fault injection hooks for protocols
cmd/*        lockcheck (bug hunt on the lockserver), simcheck (hashes for wasmcheck)
```

`sys/imports_test.go` enforces the import rules:
- `sys` imports no detsim package.
- Nothing under `protocol/` imports `sim`.
- `sim` imports neither `trace` nor `hunt`.
- Only `cmd/` imports `os`.

## Determinism rules

- No wall clock, real sockets, goroutines, `math/rand` v1 or global random
  source in programs or the kernel.
- Map iteration order must never reach behavior. Sort keys.
- Integers only: time is microseconds, probabilities are parts per million.
- Stream ids and named stream derivations never change once committed.
- `Note`, `Inspect`, `StateString` and observers never change a run or its hash.
- Changing record encoding or run semantics raises `sim.Version`.

## Gate

Every commit must pass all of this on a clean checkout (`git clean -fdx`):

```
go build ./... && go vet ./...
go test ./... && go test -tags simfaults ./...
GOOS=js GOARCH=wasm go build ./...
scripts/wasmcheck.sh                      # needs node
go run -tags simfaults ./cmd/lockcheck    # must still report seed 139
golangci-lint run ./... && golangci-lint run --build-tags simfaults ./...
```

## Commits

- Never commit to or push `main`. Work on a branch. Do not push unless asked.
- One logical step per commit. Each commit must build, pass the gate and be
  reviewable alone.
- Conventional commit subjects (`feat!:`, `fix:`, `docs:`, `test:`, `chore:`).
