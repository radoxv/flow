# Changelog

User-visible changes, newest release first.

## [Unreleased]

## 0.2.0

- `flow.window`: replace linear `O(W)` window lookup and free-slot scans in
  `WindowEngine` with a fixed-capacity open-addressing hash index on
  `(key, start_ns, end_ns)` using backward-shift deletion (for `.tumbling` and
  `.sliding`) paired with a `[]u64` CTZ free-slot bitmap, preserving exact
  emission ordering, `accept_events_atomic` rollback/commit parity, diagnostic
  counters, and zero post-init hot-path allocations.
- `flow.window`: replace linear `O(P)` source scans in `WatermarkTracker` with
  a preallocated iterative min-segment tree (`O(log P)` updates with
  early-exit) using explicit `{valid, val}` leaf nodes and `active_count` /
  `active_without_wm` tracking, handling real `min_i64`, `0`, and `max_i64`
  watermarks without sentinel collisions.
- `flow.window`: add bounded Two-Stack Sliding Window Aggregator `Swag[T]`
  (`SwagConfig`, `CombineFn[T]`, `new_swag`, `push`, `pop`, `query`, `clear`,
  `destroy`) backed by preallocated `memory.Buffer[T]` storage for `O(1)`
  amortized `push`/`pop` and `O(1)` worst-case `query` over arbitrary total
  associative semigroups/monoids (including non-invertible and non-commutative
  operators in exact oldest-to-newest `front_agg ⊗ back_agg` order).
- CI/release: update `v_deps` pins in `.github/workflows/ci.yml` and enable
  `attach_drift_evidence: true` in `.github/workflows/release.yml`.

## 0.1.2

- Preserve caller writer errors from `CheckpointStore.export_to` unchanged,
  even when their codes collide with journal errors.

## 0.1.1

- Preserve caller writer errors from `TelemetrySpool.export_to` unchanged,
  even when their codes collide with journal errors.

## 0.1.0 — 2026-12-11

Initial open-source release under the MIT License.

- `flow`: bounded concurrent `Channel[T]` over `collections.queue.Ring[T]` with
  explicit `BackpressurePolicy` (`.block`, `.drop_newest`, `.drop_oldest`
  returning evicted items in `SendResult[T]`, `.fail_fast`), cooperative
  `base.context.Context` cancellation/deadlines, exact conservation stats,
  bounded `Batch[T]` over `memory.Buffer[T]` with `drop_front` prefix
  consumption and optional `base.resources.Budget`, zero-boxing pull/push fused
  pipelines (`SourceRef`, `StageRef`, `BatchSinkRef`, `ItemSinkRef`,
  `SliceSource`, `DropFn`, `run_batch_pipeline`, `pump_to_channel`,
  `drain_channel_to_sink`), and `storage.journal`-backed `CheckpointStore` with
  honest `DeliveryMode` (`.at_most_once` / `.at_least_once`), steady-state
  reserved compaction headroom (`min_checkpoint_store_bytes`), monotonic
  epoch/offset checks, crash-safe compaction recovery, `sync()` fencing,
  `run_checkpointed_batch`, and `tasks.byteio` export.
- `flow.window`: tumbling, sliding, and session `WindowEngine` with explicit
  `ClockDomain` (`.event_time` / `.processing_time`), deterministic
  `base.clock.ManualClock` support, multi-source monotonic `WatermarkTracker`
  with explicit source idleness and strict regression checks, explicit
  `LatePolicy` (`.drop`, `.side_output`, `.fail`), `accept_events_atomic`,
  `is_fully_late_ns`, and associative monoid aggregators (`StatsAggregate`
  backed by `kernels.stats.Moments` + `kernels.numeric.Accumulator`, plus
  checked exact `IntAggregate`).
- `flow.telemetry`: zero-heap dimensional `Sample` (`base.clock.Timestamp`,
  `kernels.units.Quantity`, `SampleQuality`, bit-exact identical-unit
  `convert`), bounded columnar SoA `SampleBatch` with unit normalization and
  `QualityPolicy`, zero-boxing `SensorRef` and `SliceSensor` pull adapters,
  `storage.journal`-backed offline `TelemetrySpool` (`TSMP` 80B / `TSPM` 72B)
  with explicit `LossPolicy` (`.fail_fast`, `.drop_newest`, `.drop_oldest`
  append-before-compact crash safety), explicit `max_total_bytes` headroom,
  acknowledgement/compaction, `open_instance_id`-bound `SpoolCursor`, `sync()`
  fencing, `tasks.byteio` export, and `(sensor_id, channel_id)`-keyed
  unit-normalized `TelemetryWindow` with atomic `accept_batch` and
  `TelemetryLateEventBatch`.
- Strictly acyclic Phase-03 runtime dependency DAG over `radoxv/base`,
  `radoxv/memory`, `radoxv/kernels`, `radoxv/collections`, `radoxv/tasks`, and
  `radoxv/storage` with zero network transport dependencies. Verified on V 0.5.3
  (default GC and `-gc none`: 0 leaks under ASan/LSan/UBSan, 0 races under
  TSan, `vlint` schema v2 policy with 68/68 rules enabled, and 3 owner-approved
  DRIFT behaviour contracts / 30 verified cases with 173/173 contract mutants
  killed).
