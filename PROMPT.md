# Build: a stream processing engine with real exactly-once semantics under crashes, proven not just claimed

Implement a stream processing engine (windowed aggregation, joins between streams, stateful operators) with watermark-based event-time processing and exactly-once processing guarantees under operator crashes and restarts — verified with a harness that actually crashes operators mid-processing and checks for duplication or loss.

## Why brutal
- "Exactly-once" is one of the most frequently claimed-but-not-actually-achieved properties in stream processing. Achieving it requires either transactional sink writes coordinated with checkpointed state, or idempotent output design, correctly coupled to a checkpointing protocol (Chandy-Lamport style distributed snapshot or similar) — get the coordination wrong and you get "at-least-once with extra steps," which looks identical in the happy path.
- Watermarks and event-time windowing under out-of-order arrival require correctly deciding when a window is "done" versus when to handle late data (drop, side-output, or retroactively update) — and this interacts with exactly-once state management in subtle ways during recovery.
- State checkpointing for stateful operators (windowed aggregates, stream-stream joins) must be consistent across the whole pipeline at a single logical point, not just per-operator — a naive per-operator checkpoint can recover to a globally inconsistent state.
- Crash recovery must resume exactly where processing left off with no gap and no duplicate side effects at the sink — this must be tested by actually crashing the process, not simulated abstractly.

## Requirements
1. A dataflow engine with stateful operators: windowed aggregation (tumbling, sliding, session windows), stream-stream joins, and watermark propagation with a configurable lateness policy.
2. Consistent distributed checkpointing across the whole operator graph (implement a real snapshot algorithm; Chandy-Lamport or the Flink-style barrier approach, defended).
3. Exactly-once sink semantics: either transactional writes coordinated with checkpoints, or a documented idempotency scheme, with the mechanism proven under crash injection.
4. Crash and recovery: kill any operator process at any point (including mid-checkpoint, mid-barrier-propagation) and resume correctly from the last consistent checkpoint.
5. Late data handling: a defined, tested policy for data arriving after its window's watermark has passed (drop with metric, or retroactive update with defined semantics).
6. Backpressure: the engine must not lose data or OOM under a burst that exceeds sustained processing rate; state your policy.
7. Throughput and latency reported under normal operation, and recovery time reported after crash injection.

## Harness and tests
- **Crash-injection exactly-once verification, the centerpiece:** run a pipeline with a known input stream (every event tagged with a unique, checkable ID) and a sink that records every output. Inject process kills at random points — including mid-checkpoint and mid-barrier — across thousands of runs with different kill timing, restart, and let the pipeline finish processing the full input. Verify the sink's output set is exactly correct: every input processed exactly once in its effect, zero duplicates, zero losses. This is the entire point of the project; report the pass rate honestly, and if it isn't 100%, that's the real finding.
- **Watermark/late-data correctness:** feed input with a known, controlled out-of-order pattern and verify windowed aggregates match a from-scratch offline computation over the complete, correctly time-ordered dataset, including verifying the late-data policy behaves exactly as specified.
- **Global checkpoint consistency:** verify that a recovered checkpoint represents a single consistent global state (no operator recovers to a point "ahead of" or "behind" what its upstream/downstream recovered to), checked via a consistency invariant you define and assert after every crash-recovery cycle.
- **Backpressure stress:** feed a burst far exceeding sustained throughput and verify the stated policy (buffering with bounds, load shedding with accounting, or blocking upstream) is what actually happens, measured.
- **Join correctness under crash:** specifically stress a stateful stream-stream join operator with crash injection during the join, verifying no duplicate or missing join results.
- **Throughput/latency/recovery-time benchmark:** report sustained throughput, p99 processing latency, and time-to-recover after a crash, across a range of state sizes.

## Deliverable
A complete, buildable implementation plus the verification harness as a runnable CLI. Use git and commit incrementally so progress is inspectable. Write a README stating: the architecture and why you chose it, the invariants you rely on, your measured results against ground truth or the reference implementation, and an explicit limits section — what this cannot do, and why. Any number in the README you did not actually measure must be labeled unmeasured. Never report a metric you did not compute.

Scope note: this is a multi-day-sized problem for a human team. Do not deliver a sketch, a skeleton, a subset, or a "production-ready foundation". Build the real thing, run the harness, fix what it finds, and iterate until the numbers are genuinely good.

DO NOT ASK ME ANY QUESTIONS. MAKE ASSUMPTIONS. DO NOT STOP UNTIL YOU ARE CONVICTED OF THE PERFECTION OF YOUR WORK
