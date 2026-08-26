# streamengine

`streamengine` is an exactly-once stream-processing engine core written in Go: a process-per-operator dataflow runtime that moves records over length-prefixed binary TCP frames, achieves exactly-once output through asynchronous barrier snapshotting (Chandy–Lamport style alignment), durable per-operator checkpoints with ack/COMPLETE markers, and a two-phase staged→committed sink epoch protocol — with built-in event-time watermarks, tumbling/sliding/session windows, a bounded interval join, and deterministic crash-point fault injection for exercising recovery.

## Features

- **Exactly-once end-to-end pipeline**: barrier alignment at multi-input operators + durable snapshots + sink commit protocol (staged file is `rename(2)`d into `committed/` only after every operator has acked the checkpoint; a monotonic `committed_upto` watermark drives idempotent re-commits after crashes).
- **Asynchronous barrier snapshotting**: when a checkpoint barrier arrives on any input channel, post-barrier frames are stashed (up to 1M frames per channel) and replayed after alignment completes, so in-flight data is never lost or duplicated.
- **Durable checkpoint store**: fsync'd atomic writes (temp file + rename + dir sync), one ack file per operator per checkpoint, a `COMPLETE` marker once all operators have acked, restore of the newest snapshot `≤ max complete`, snapshot GC above the recovered point, and checkpoint-directory GC keeping roughly the last two epochs.
- **Event-time watermarks**: the source tracks the max event timestamp and emits `maxTs − ood_ms` before each event and `maxTs + ood_ms` at EOS; window/join state is pruned as watermarks advance.
- **Windowing**: tumbling and sliding time windows (`size_ms`, optional `slide_ms`) and session windows with gap merging (`gap_ms`); late events are either dropped (counted) or side-output to `<work>/sink/late.jsonl`.
- **Bounded interval inner join**: two-input stream join keyed by string key within `±bound_ms`, with watermark-driven pruning of both sides.
- **Binary wire protocol**: 5-byte header (LE uint32 payload length + kind byte) over frames of kind data / watermark / barrier / EOS / raw, capped at 16 MiB.
- **Buffered async egress**: each downstream connection gets a dedicated writer goroutine with batched flushes (drains up to 512 queued frames per wake-up, 1 ms flush ticker); barriers and EOS use a synchronous enqueue path for strict ordering.
- **Crash injection for recovery testing**: named fault points (`src_pre_snap`, `src_post_ack`, `op_pre_snap`, `op_post_ack`, `sink_post_ack`, `join_mid_align`) triggered via `STREAMD_FAULT_POINT` / `STREAMD_FAULT_CKPT`; the process exits with code 99 so a supervisor can restart it against the same work directory.
- **Observability**: every operator prints periodic `STATS {...}` JSON lines (in/out counters) and the sink writes final latency percentiles to `<work>/state/done`.

## Architecture

All code lives under `internal/` (~1,794 lines across 4 packages); nothing outside the module can import it, by design.

```
internal/
├── wire/    Binary frame codec shared by every process
├── rt/      Operator runtime: sockets, barrier alignment, snapshot/restore, fault injection
├── ckpt/    Durable checkpoint layout: atomic writes, acks, COMPLETE markers, GC
└── ops/     Operators: source, map, window, join, sink
```

**Execution model.** Each operator runs as its own OS process via `rt.RunOp(cfg OpConfig, op Operator)` (`internal/rt/runtime.go`). On boot it prints `LISTEN <port>`, restores its newest complete snapshot (if any), accepts exactly `cfg.Upstreams` inbound TCP connections (arrival order defines upstream index 0..N−1), dials each address in `cfg.DownstreamAddrs` (retrying up to 60 s), and enters a single-threaded main loop. Sources (zero upstreams) implement the optional `Driver` interface and pump their input inside `Drive(ctx)`.

**Key types.**

- `wire.Frame{Kind, Data{Key,Ts,ID,Val,IngestNS}, Wm, CkptID, Bytes}` — the unit of transfer. Data payloads are packed as key-length-prefixed string + four LE uint64s.
- `rt.Operator` interface: `Restore([]byte) error`, `Snapshot() ([]byte, error)`, `Handle(rt.Env)`, `Booted(recovered uint64)`. Optional capabilities: `Driver` (sources), `BarrierHook.BeforeCheckpoint(c)` (flush before snapshotting), `Finisher.AfterEOS()` (final flush/stats).
- `rt.Ctx`: `EmitData` / `EmitWm` / `EmitRaw` / `Fatal` / `Checkpoint` callbacks handed to sources; emissions fan out to all downstream connections.

**Barrier alignment algorithm** (`operator.onBarrier` / `completeAlignment` / `replayStashes`): the runtime keeps per-input `blocked` flags, `got[]` bits, and frame stashes under one mutex. First barrier seen starts alignment at that checkpoint ID; each input that delivers it is blocked and stashed; once all inputs deliver the same ID, the operator snapshots state → saves it → writes its ack → synchronously forwards the barrier downstream → marks the global checkpoint COMPLETE if all acks exist → unblocks inputs and replays stashed frames (which may immediately trigger the next alignment round). Barrier regression is a fatal error.

**Checkpoint/sink durability** (`internal/ckpt/ckpt.go`, `internal/ops/sink.go`):

```
<work>/meta.json                      op list
<work>/state/<op>/snap-<c>.json       operator snapshots
<work>/ckpt/<c>/ack-<op>              per-op ack (O_CREATE|O_EXCL ⇒ write-once)
<work>/ckpt/<c>/COMPLETE              set once all ops acked
<work>/sink/staged-<c>.jsonl          sink output for epoch c (append + fsync)
<work>/sink/committed/out-<c>.jsonl   committed epoch (renamed from staged)
<work>/state/committed_upto           highest committed epoch
<work>/state/done                     final stats JSON at EOS
```

The sink appends raw result lines to the current staged epoch file; on `BeforeCheckpoint(c)` it flushes+fsyncs and closes the file. A background commit loop polls `MaxComplete` and renames each newly-complete epoch's staged file to committed (a no-op if already committed), advancing `committed_upto`. On restart, `Booted` re-commits any epochs between `committed_upto` and the recovered snapshot — making commits idempotent under crash/retry.

**Operators** (`internal/ops/`):

- **Source** reads JSONL events `{"id":uint64,"ts":int64,"key":string,"val":int64}`, seeks to its saved byte offset on recovery, emits watermarks around each record, and checkpoints every `ckpt_every_events` events (default 500).
- **Map** passes data/raw frames through unchanged (stateless).
- **Window** maintains per-key buckets: tumbling/sliding insertion computes overlapping slide-aligned buckets via floor division (`floorDiv`); sessions merge on insert with insertion sort by start time; watermark advance fires due windows and prunes. Bucket/session hashes use the murmur3 finalizer (`mixID`) as a cheap content fingerprint; `MinIngest` carries the earliest ingest timestamp through aggregation for latency stats.
- **Join** buffers entries per side per key, emits matches within `±bound_ms`, drops late arrivals, prunes both sides below `wm − bound_ms`.
- **Sink** stages emitted raw JSON lines per epoch and owns the commit loop plus final percentile stats (`p50_ns`, `p99_ns`, `max_ns` measured from source ingest timestamp to commit time).

## Requirements

- Go ≥ 1.26 (declared in `go.mod`; verified with go1.26.1 on darwin/arm64).
- Standard library only — no third-party dependencies.
- POSIX-ish filesystem semantics (`os.Rename`, `File.Sync`); developed and verified on macOS.

## Build & Setup

Verified commands (run in this session on go1.26.1 darwin/arm64):

```sh
go build ./...   # compiles all 4 internal packages
go vet ./...     # clean
```

That's the entire setup — there is no binary target in this repository (see Limitations).

## Usage

There is no CLI and no test harness in the tree, so these examples document the embedding contract read directly from the source; they cannot be executed as-is because no `main` package ships here (see Limitations §10).

An external launcher is expected to: create the work tree with `ckpt.EnsureTree(work, []string{"src","win","snk"})`, start each operator process (which prints `LISTEN <port>`), collect those ports, and pass them as `DownstreamAddrs` of downstream processes.

Embedding a source:

```go
cfg := rt.OpConfig{
    Role:            "source",
    Name:            "src",
    Work:            "work",
    Upstreams:       0,
    DownstreamAddrs: []string{"127.0.0.1:9001"}, // window operator's LISTEN port
    Params:          json.RawMessage(`{"path":"events.jsonl","ood_ms":100,"ckpt_every_events":500}`),
}
err := rt.RunOp(cfg, ops.NewSource())
```

Input file format (JSON Lines):

```json
{"id":1,"ts":1700000000000,"key":"a","val":5}
{"id":2,"ts":1700000001500,"key":"a","val":7}
```

Embedding a window operator (params parsed by `rt.ParseParams`):

```go
cfg := rt.OpConfig{
    Role:            "compute",
    Name:            "win",
    Work:            "work",
    Upstreams:       1,
    DownstreamAddrs: []string{"127.0.0.1:9002"}, // sink's LISTEN port
    Params:          json.RawMessage(`{"kind":"sliding","size_ms":60000,"slide_ms":10000,"lateness":"side_output"}`),
}
w := ops.NewWindow()
// w.SetIdentity("win", "work") is available for operators needing name/work.
_ = w.Configure(cfg.Params)
err := rt.RunOp(cfg, w)
```

Window kinds: `"tumbling"`/default uses `size_ms` (slide defaults to size); `"session"` merges events per key within `gap_ms`. Lateness policy `"drop"` counts late events; `"side_output"` appends them to `<work>/sink/late.jsonl` as `{"t":"late","k":...,"ts":...,"id":...,"wm":...}`.

Window results reach the sink as raw JSON lines shaped like:

```json
{"t":"w","k":"a","ws":1699999980000,"we":1700000040000,"n":2,"s":12,"h":1099511628211,"ing":1700000000000000}
```

A two-stream join uses `Upstreams: 2` with `{"bound_ms":5000}` params and emits `{"t":"j","k":key,"a":idA,"b":idB,"ta":0,"tb":0,"ing":...}` records.

Operator stdout protocol tokens (parseable by a launcher): `LISTEN <port>`, `RECOVERED <op> <ckptID>`, `STATS {"op":...,"in":...,"out":...,"ts_ns":...}` every 500 ms, `FAULT <point> <ckptID>` followed by exit code 99, and `OPDONE <op>` at end-of-stream.

Fault-injection environment variables:

```sh
STREAMD_FAULT_POINT=src_post_ack STREAMD_FAULT_CKPT=3 ./operator-process
# kills the process right after it acked checkpoint 3 — restart it to exercise recovery
```

Recovery artifacts after a crash: restart the same command line; each operator reloads `snap-<newest ≤ maxComplete>.json`, the sink re-commits missed epochs, and stale snapshots/staged files above the recovered point are garbage-collected.

## Running Tests & Benchmarks

```sh
go test ./...                          # run: reports "no test files" for all 4 packages
go test -bench . -benchtime 1x ./...   # run: no benchmarks registered
```

No `_test.go` files and no benchmarks exist in this repository.

## Measured Results

Everything below was produced by running the listed commands in this session (go1.26.1, darwin/arm64). Anything not listed is **unmeasured**.

| Check | Command | Result |
|---|---|---|
| Compile | `go build ./...` | success (after the two fixes in §9) |
| Static analysis | `go vet ./...` | clean, no findings |
| Tests | `go test ./...` | 4 packages, `[no test files]` each — 0 tests executed |
| Benchmarks | `go test -bench . -benchtime 1x ./...` | none registered |
| Formatting | `gofmt -l .` | 5 files flagged (alignment-only diffs, see §10) |
| Code size | `wc -l internal/*/*.go` | 1,794 lines across 8 files |

Throughput, latency percentiles, recovery time, and exactly-once behavior under fault injection are **unmeasured** — the repository contains no driver/binary capable of running a pipeline end-to-end (§10).

## Fixed during documentation

Two minimal fixes were required to make `go build ./...` succeed; both are additive/restorative, none change behavior:

1. **`internal/rt/runtime.go` — restored the `Checkpoint func(c uint64)` field into the `Ctx` struct.** The field had been left dangling *outside* the struct's closing brace (followed by a stray `}`), which was a syntax error making the whole module unbuildable. The field is used by `internal/ops/source.go:100` via `ctx.Checkpoint(...)`.
2. **`internal/rt/runtime.go` — added package-level `Fatalf(format string, args ...any)`.** `internal/ops/sink.go` calls `rt.Fatalf(...)` in five places, but only an unexported method `(*operator).Fatalf` existed; the build failed with `undefined: rt.Fatalf`. The new function delegates to the existing package-level `Fatal`.

No other source files were touched. The `gofmt -l` formatting drift (struct-field alignment, label indentation in 5 files) was deliberately left alone since it does not affect any documented command.

## Limitations & Known Issues

- **No entry point.** Despite `.gitignore` referencing a `streamd` binary and `bin/` directory, the repository contains no `main` package, so nothing in this tree can be executed end-to-end. Building a topology requires an out-of-tree launcher that implements the `LISTEN` handshake described in §6.
- **Non-source operators never receive a live `Ctx`.** Only the source obtains one (via `Driver.Drive`, `source.go:59`). `MapOp`, `WindowOp`, and `JoinOp` store a `ctx` field but nothing assigns it, so their first handled event would dereference nil and panic. Wiring contexts to non-driver operators requires an interface change (e.g., extending `Booted` or adding a setter called by `RunOp`) — out of scope for documentation-time minimal fixes.
- **No tests or benchmarks.** All correctness claims rest on code reading, not verification; `go test` executes zero tests.
- **Formatting drift.** `gofmt -l` flags 5 files (whitespace/alignment only).
- **Latency statistics include commit polling delay.** Sink percentiles measure ingest→commit wall-clock, where commit is driven by a 3 ms polling loop — they are not pure processing latency.
- **Single-host TCP only.** Listeners bind `127.0.0.1:0`; there is no TLS/auth, no cross-node transport, no backpressure beyond channel capacity (4,096 inbox / 8,192 outbound frames — a slow downstream blocks the emitting loop).
- **Alignment memory bound.** Up to 1M frames may be stashed per input channel during barrier alignment; exceeding that aborts the process.
- **JSON snapshots.** Operator state serializes as JSON — simple but verbose and slower than binary encodings for large window/join states.
- **Join records carry placeholder timestamps.** `ta`/`tb` fields in join output are always written as 0 rather than the matched sides' event timestamps.
- **Protocol nit.** The declared frame length in the header is enforced only for raw frames; data-frame parsing derives sizes from the embedded key length instead of validating against `n`.
