# Changelog

User-visible changes, newest release first.

## [Unreleased]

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
