# Module `flow.telemetry` (`telemetry/`)

- **Import:** `import flow.telemetry`
- **V6 Atlas Surface:** `telemetry` (P1)
- **DAG Layer:** Layer 1 (imports `flow` and `flow.window` internally)
- **External Runtime Imports:** `base.errors`, `base.context`, `base.clock`, `memory`, `kernels.units`, `storage.journal`, `storage.pages`, `tasks.byteio`, `sync.stdatomic`, `math`
- **DRIFT Contract:** [`.drift/contracts/flow-telemetry.toml`](../../.drift/contracts/flow-telemetry.toml)

## 1. Responsibilities

1. **Zero-Heap Dimensional Measurement (`Sample`):** pairs `sensor_id`,
   `channel_id`, `seq`, validated `base.clock.Timestamp`, dimensional
   `kernels.units.Quantity`, and explicit `SampleQuality` (`.good`,
   `.uncertain`, `.bad`; `.unset` fails closed). Zero heap pointers make
   `Sample` directly usable inside `flow.Channel[Sample]` and `flow.Batch[Sample]`
   with zero `-gc none` leaks.
2. **Columnar Bounded Batch (`SampleBatch`):** fixed-capacity Structure-of-Arrays
   (SoA) buffer backed by `memory.Buffer`, normalizing every admitted sample
   into a declared `canonical_unit` (`kernels.units.Unit`) and enforcing an
   explicit `QualityPolicy` (`.accept_all`, `.good_and_uncertain`, `.good_only`).
3. **Zero-Boxing Sensor Pull Adapter (`SensorRef` & `SliceSensor`):** adapts
   device/protocol readers without network dependencies or V interface boxing,
   enforcing `base.context.Context` cancellation/deadlines and fail-closed
   sample validation on every reading.
4. **Offline Spool on `storage.journal` (`TelemetrySpool` & `SpoolCursor`):**
   normalizes samples into `cfg.canonical_unit` on append (bit-exact fast path
   when already in `canonical_unit`), persists fixed-width 80-byte `TSMP`
   records (preserving `base.clock.TimeSource` losslessly) in CRC32C-framed
   `storage.journal` logs with explicit `max_total_bytes` (validated >=
   `min_spool_bytes(max_samples) = 408 + 116 * max_samples` for guaranteed
   compaction headroom), explicit `LossPolicy` (`.fail_fast`, `.drop_newest`,
   `.drop_oldest` using append-before-compact with atomic `TSPM(floor_seq)`
   commit point; note that `.drop_oldest` performs immediate `O(max_samples)`
   journal compaction when full to keep disk usage bounded and invalidates
   open cursors), crash-finishing compaction on reopen, strict `TSPM` presence
   and invariant validation, explicit `sync()` error fencing, explicit
   `ack_up_to` + `compact_acked` (returning net bytes reclaimed), fallible
   `SpoolCursor` replay bound to both `open_instance_id` and compaction
   generation (skipping snapshot markers, mapping compaction or close/reopen
   invalidation to `err_cursor_invalidated`), and `tasks.byteio` export.
5. **Unit-Normalized Window Aggregation (`TelemetryWindow`):** requires
   `window_config.clock_domain == .event_time`, keys windows by composite
   `(sensor_id, channel_id)` (never mixing distinct channels of the same
   sensor, and never interning dropped-only keys), validates samples, enforces
   `QualityPolicy`, converts compatible physical units into `canonical_unit`,
   makes `accept_batch` fully atomic across unit, lateness, and window/side-output
   capacity bounds, returns `TelemetryLateEventBatch` carrying `(sensor_id,
   channel_id)` from `drain_side_output()`, maps window errors to
   `flow.telemetry` error codes, and delegates windowing to
   `flow.window.WindowEngine`.

> **Non-Hard-Real-Time Disclosure:** `flow.telemetry` makes no hard real-time,
> WCET, or functional-safety guarantees. Network drivers (OPC UA, MQTT, Modbus)
> belong in external transport/IoT packages and plug in via `SensorRef`.

## 2. On-Disk Binary Formats (Little-Endian, inside `storage.journal`)

### `TSMP` Sample Record Payload (80 Bytes Exact)
| Offset | Size | Field | Invariant |
|---|---|---|---|
| `0` | 4 | `magic` | `'TSMP'` |
| `4` | 2 | `version` | `u16(1)` |
| `6` | 1 | `quality` | `1 = good`, `2 = uncertain`, `3 = bad` |
| `7` | 1 | `ts_source` | `1 = system_utc`, `2 = system_local`, `3 = manual` (`0` or `> 3` corrupt) |
| `8` | 8 | `sensor_id` | non-zero `u64` |
| `16` | 4 | `channel_id` | `u32` |
| `20` | 4 | `spool_max_samples` | positive `u32` equal to `SpoolConfig.max_samples` (mismatch on reopen fails `err_invalid_config`) |
| `24` | 8 | `seq` | `u64` |
| `32` | 8 | `ts_sec` | `i64` UTC seconds |
| `40` | 4 | `ts_nsec` | `0..999_999_999` |
| `44` | 2 | `ts_off_m` | `-1439..+1439` (`0` when `ts_off_k != 1`) |
| `46` | 1 | `ts_off_k` | `0 = utc_z`, `1 = fixed_offset`, `2 = unknown_local` |
| `47` | 1 | `ts_fdig` | `0..9` |
| `48` | 8 | `value_bits` | IEEE-754 finite `f64` bits (normalized in `canonical_unit`) |
| `56` | 8 | `dim` | 8 signed `i8` exponents in order: `[length, mass, time, current, temperature, amount, luminous, information]` |
| `64` | 8 | `unit_scale_bits` | IEEE-754 finite `> 0.0` `f64` bits |
| `72` | 8 | `unit_offset_bits` | IEEE-754 finite `f64` bits |

### `TSPM` Spool Metadata Snapshot Payload (72 Bytes Exact)
| Offset | Size | Field | Invariant |
|---|---|---|---|
| `0` | 4 | `magic` | `'TSPM'` |
| `4` | 2 | `version` | `u16(1)` |
| `6` | 2 | `reserved` | `0` |
| `8` | 8 | `floor_seq` | earliest retained logical `storage.journal` seq (`>= 1`; records `< floor_seq` ignored on recovery) |
| `16` | 8 | `acked_seq` | highest acknowledged `storage.journal` record sequence |
| `24` | 8 | `dropped_oldest` | cumulative samples evicted under `.drop_oldest` |
| `32` | 8 | `dropped_newest` | cumulative samples dropped under `.drop_newest` (persisted at compaction) |
| `40` | 8 | `acked_compacted` | cumulative acknowledged samples reclaimed by `compact_acked()` |
| `48` | 8 | `dim` | canonical unit 8 `i8` exponents (validated bit-exact on reopen) |
| `56` | 8 | `unit_scale_bits` | canonical unit scale bits (validated bit-exact on reopen) |
| `64` | 8 | `unit_offset_bits` | canonical unit offset bits (validated bit-exact on reopen) |

## 3. Error Codes (`50200..50299`)

| Constant | Code | `base.errors.Code` | Condition |
|---|---:|---|---|
| `err_invalid_config` | `50201` | `.invalid_input` | `.unset` policy, invalid canonical unit, non-positive capacity, insufficient `max_total_bytes`, `.processing_time` in `TelemetryWindowConfig`, empty path |
| `err_uninitialized` | `50202` | `.invalid_input` | Operation on zero-value struct |
| `err_closed` | `50203` | `.closed` | Operation on closed `TelemetrySpool` |
| `err_invalid_sample` | `50204` | `.invalid_input` | Zero `sensor_id`, invalid timestamp/unit, non-finite value, `.unset` quality |
| `err_dimension_mismatch` | `50205` | `.invalid_input` | Sample, batch, or reopened spool unit incompatible with `canonical_unit` |
| `err_full` | `50206` | `.limit_exceeded` | `SampleBatch` full or `TelemetrySpool` full under `LossPolicy.fail_fast` |
| `err_limit_exceeded` | `50207` | `.limit_exceeded` | Spool journal byte limit or active window/side-output limit exceeded |
| `err_canceled` | `50208` | `.canceled` | `base.context.Context` canceled |
| `err_deadline_exceeded` | `50209` | `.timeout` | `base.context.Context` deadline exceeded |
| `err_invalid_context` | `50210` | `.invalid_input` | Uninitialized `base.context.Context` |
| `err_corrupt_spool` | `50211` | `.corrupt` | Corrupt `TSMP`/`TSPM` payload or `storage.journal` CRC/truncation failure |
| `err_io_failed` | `50212` | `.unavailable` | Underlying journal or sensor I/O failure (fences spool pending reopen) |
| `err_overflow` | `50213` | `.invalid_input` | Arithmetic or timestamp overflow |
| `err_late_sample` | `50214` | `.conflict` | Late telemetry sample rejected atomically under `window.LatePolicy.fail` |
| `err_invalid_input` | `50215` | `.invalid_input` | Nil callback, out-of-bounds index, regressive/invalid `ack_up_to`, or invalid unit |
| `err_cursor_invalidated` | `50216` | `.conflict` | `SpoolCursor` invalidated by spool compaction (`compact_acked` or `.drop_oldest`) |
| `err_watermark_regression` | `50217` | `.conflict` | `TelemetryWindow.advance_watermark` called with regressive watermark |

`TelemetrySpool.export_to` returns writer errors unchanged, even if a writer
error code matches a journal error code. Cancellation detected by the spool or
journal still returns `err_canceled` (`.canceled`).

## 4. Public API Surface

```v
pub const spool_sample_magic = [u8(`T`), `S`, `M`, `P`]!
pub const spool_meta_magic = [u8(`T`), `S`, `P`, `M`]!
pub const spool_format_version = u16(1)
pub const spool_sample_bytes = 80
pub const spool_meta_bytes = 72

pub enum SampleQuality { unset, good, uncertain, bad }
pub enum QualityPolicy { unset, accept_all, good_and_uncertain, good_only }
pub enum LossPolicy { unset, fail_fast, drop_newest, drop_oldest }
pub enum SamplePushStatus { unset, accepted, filtered_quality }
pub enum SpoolAppendStatus { unset, appended, dropped_newest, dropped_oldest, filtered_quality }
pub enum TelemetryAcceptStatus { unset, accepted, filtered_quality, late_dropped, late_side_output }

pub struct Sample {
pub:
	sensor_id  u64
	channel_id u32
	seq        u64
	ts         clock.Timestamp
	quantity   units.Quantity
	quality    SampleQuality
}
pub fn new_sample(sensor_id u64, channel_id u32, seq u64, ts clock.Timestamp, quantity units.Quantity, quality SampleQuality) !Sample
pub fn (s Sample) validate() !
pub fn (s Sample) convert(target units.Unit) !Sample
pub fn (s Sample) timestamp_ns() !i64

pub struct SampleBatchConfig {
pub:
	capacity       int
	canonical_unit units.Unit
	quality_policy QualityPolicy
	zero_on_clear  bool
}
pub fn (c SampleBatchConfig) validate() !

pub struct SampleBatch { ... }
pub fn new_sample_batch(cfg SampleBatchConfig) !SampleBatch
pub fn batch_from_samples(samples []Sample, cfg SampleBatchConfig) !SampleBatch
pub fn (mut b SampleBatch) push(s Sample) !SamplePushStatus
pub fn (b &SampleBatch) at(index int) !Sample
pub fn (b &SampleBatch) len() int
pub fn (b &SampleBatch) cap() int
pub fn (b &SampleBatch) unit() units.Unit
pub fn (b &SampleBatch) is_empty() bool
pub fn (b &SampleBatch) is_full() bool
pub fn (b &SampleBatch) filtered_quality_count() u64
pub fn (b &SampleBatch) values_view() !memory.View[f64]
pub fn (b &SampleBatch) timestamps_ns_view() !memory.View[i64]
pub fn (b &SampleBatch) sensor_ids_view() !memory.View[u64]
pub fn (b &SampleBatch) qualities_view() !memory.View[SampleQuality]
pub fn (mut b SampleBatch) clear()
pub fn (mut b SampleBatch) destroy()

pub type SensorReadFn = fn (mut bctx.Context, voidptr) !(Sample, bool)
pub struct SensorRef { ... }
pub fn new_sensor_ref(read_fn SensorReadFn, user_data voidptr) !SensorRef
pub fn (s SensorRef) read(mut ctx bctx.Context) !(Sample, bool)
pub struct SensorReadReport {
pub:
	read_count             int
	accepted_count         int
	filtered_quality_count int
	reached_eof            bool
}
pub fn (s SensorRef) read_into_batch(mut ctx bctx.Context, mut dst SampleBatch, max_reads int) !SensorReadReport

pub struct SliceSensor { ... }
pub fn new_slice_sensor(samples []Sample) SliceSensor
pub fn (mut s SliceSensor) as_sensor_ref() SensorRef
pub fn (s &SliceSensor) remaining() int

pub fn min_spool_bytes(max_samples int) !u64

pub struct SpoolConfig {
pub:
	max_samples     int
	max_total_bytes u64
	canonical_unit  units.Unit
	quality_policy  QualityPolicy
	loss_policy     LossPolicy
	durability      pages.DurabilityMode
	recovery        journal.RecoveryMode
}
pub fn (c SpoolConfig) validate() !

pub struct SpoolMeta {
pub:
	status      SpoolAppendStatus
	journal_seq u64
	synced      bool
}
pub struct SpoolStats {
pub:
	offered          u64
	appended         u64
	retained         u64
	filtered_quality u64
	dropped_newest   u64
	dropped_oldest   u64
	rejected_full    u64
	floor_seq        u64
	acked_seq        u64
	acked_compacted  u64
}
pub struct SpooledSample {
pub:
	journal_seq u64
	sample      Sample
}

pub struct SpoolCursor { ... }
pub fn (mut c SpoolCursor) next(ctx &bctx.Context, mut sp TelemetrySpool) !(SpooledSample, bool)
pub fn (mut c SpoolCursor) destroy()

pub struct TelemetrySpool { ... }
pub fn open_spool_memory(cfg SpoolConfig) !TelemetrySpool
pub fn open_spool_file(path string, cfg SpoolConfig) !TelemetrySpool
pub fn open_spool_memory_from_bytes(raw []u8, cfg SpoolConfig) !TelemetrySpool
pub fn (mut sp TelemetrySpool) append(s Sample) !SpoolMeta
pub fn (mut sp TelemetrySpool) sync() !
pub fn (mut sp TelemetrySpool) ack_up_to(journal_seq u64) !
pub fn (mut sp TelemetrySpool) compact_acked() !u64
pub fn (mut sp TelemetrySpool) replay_unacked() !SpoolCursor
pub fn (sp &TelemetrySpool) copy_raw_bytes_into(mut dst []u8) !int
pub fn (mut sp TelemetrySpool) export_to(ctx &bctx.Context, writer byteio.WriterRef) !u64
pub fn (sp &TelemetrySpool) size_bytes() u64
pub fn (sp &TelemetrySpool) stats() SpoolStats
pub fn (sp &TelemetrySpool) recovery_report() journal.RecoveryReport
pub fn (mut sp TelemetrySpool) close() !
pub fn (mut sp TelemetrySpool) destroy()

pub struct TelemetryWindowConfig {
pub:
	canonical_unit units.Unit
	quality_policy QualityPolicy
	window_config  window.WindowConfig
}
pub fn (c TelemetryWindowConfig) validate() !

pub struct TelemetryWindowResult {
pub:
	sensor_id      u64
	channel_id     u32
	span           window.WindowSpan
	unit           units.Unit
	stats          window.StatsAggregate
	is_late_firing bool
}
pub struct TelemetryBatchReport {
pub:
	accepted         u64
	filtered_quality u64
	late_dropped     u64
	late_side_output u64
}
pub struct TelemetryWindowStats {
pub:
	filtered_quality u64
	window_stats     window.WindowStats
}

pub struct TelemetryWindowBatch { ... }
pub fn (b &TelemetryWindowBatch) len() int
pub fn (b &TelemetryWindowBatch) at(index int) !TelemetryWindowResult
pub fn (mut b TelemetryWindowBatch) destroy()

pub struct TelemetryLateEvent {
pub:
	sensor_id  u64
	channel_id u32
	event_ns   i64
	value      f64
	unit       units.Unit
}
pub struct TelemetryLateEventBatch { ... }
pub fn (b &TelemetryLateEventBatch) len() int
pub fn (b &TelemetryLateEventBatch) at(index int) !TelemetryLateEvent
pub fn (mut b TelemetryLateEventBatch) destroy()

pub struct TelemetryWindow { ... }
pub fn new_telemetry_window(cfg TelemetryWindowConfig) !TelemetryWindow
pub fn (mut tw TelemetryWindow) accept_sample(s Sample) !TelemetryAcceptStatus
pub fn (mut tw TelemetryWindow) accept_batch(b &SampleBatch) !TelemetryBatchReport
pub fn (mut tw TelemetryWindow) advance_watermark(wm clock.Timestamp) !TelemetryWindowBatch
pub fn (mut tw TelemetryWindow) flush_all() !TelemetryWindowBatch
pub fn (mut tw TelemetryWindow) drain_side_output() !TelemetryLateEventBatch
pub fn (tw &TelemetryWindow) stats() TelemetryWindowStats
pub fn (mut tw TelemetryWindow) destroy()
```
