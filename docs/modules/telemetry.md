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
5. **Versioned Gorilla v2 Time-Series Block Compression (`TSGB` v2 & `TSMB` v2):**
   - Low-level bit-exact `TSGB` v2 codec (`encode_gorilla_block*`,
     `decode_gorilla_block*`, `inspect_gorilla_block`, `seek_gorilla_index_into`,
     `seek_gorilla_timestamp_into`): delta-of-delta `i64` timestamps with
     checked overflow escapes (supporting full `min_i64..max_i64`), XOR
     leading/trailing-zero `u64` IEEE-754 float compression (strictly preserving
     bit-for-bit `math.f64_bits` across `-0.0`, `+0.0`, subnormals, `+/-Inf`,
     and arbitrary NaN payloads), periodic byte-aligned restart points to locate
     starting segments (`O(1)` index lookup / `O(log R)` monotonic timestamp
     binary search, with `O(N)` full-block CRC32C and segment verification before
     mutating caller destinations), Castagnoli CRC32C verification via
     `storage.pages`, and automatic `.raw` fallback on incompressible blocks
     under `GorillaFallbackPolicy.auto_raw`.
   - `TSMB` v2 sample block encoding & `TelemetrySpool` v2 integration
     (`EncodedSampleBlock`, `encode_sample_block_v2`, `decode_sample_block`,
     `SpoolBlockConfig`, `min_block_spool_bytes`, `open_block_spool_*`,
     `TelemetrySpool.append_block`): compresses validated finite `Sample`
     batches normalized to `canonical_unit` with lossless civil timestamp
     metadata and 100% backward-compatible `TSMP` v1 decoding.
     `decode_sample_block` and `TelemetrySpool` preserve the strict
     finite-value contract (`!math.is_finite` fails closed with
     `err_corrupt_spool` `50211`). `SpoolStats` accounts uniformly in journal
     records (`offered == appended + filtered_quality + dropped_newest +
     rejected_full` holds for both `append` and `append_block`), and
     `SpoolCursor` transparently replays mixed v1 `TSMP` + v2 `TSMB` journals
     with explicit `SpooledSample.record_complete` boundaries (call
     `ack_up_to(journal_seq)` only once `record_complete == true`), immediate
     `ack_up_to` suppression on buffered blocks, error-atomic wrong-spool
     checks, and compaction-generation invalidation (`err_cursor_invalidated`
     `50216`).
6. **Unit-Normalized Window Aggregation (`TelemetryWindow`):** requires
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
| `24` | 8 | `dropped_oldest` | cumulative records (samples in v1, blocks in v2) evicted under `.drop_oldest` |
| `32` | 8 | `dropped_newest` | cumulative records dropped under `.drop_newest` (persisted at compaction) |
| `40` | 8 | `acked_compacted` | cumulative acknowledged records reclaimed by `compact_acked()` |
| `48` | 8 | `dim` | canonical unit 8 `i8` exponents (validated bit-exact on reopen) |
| `56` | 8 | `unit_scale_bits` | canonical unit scale bits (validated bit-exact on reopen) |
| `64` | 8 | `unit_offset_bits` | canonical unit offset bits (validated bit-exact on reopen) |

### `TSGB` v2 Gorilla Time-Series Block Format (44-Byte Header + Payload)
| Offset | Size | Field | Invariant |
|---|---|---|---|
| `0` | 4 | `magic` | `'TSGB'` |
| `4` | 2 | `version` | `u16(2)` |
| `6` | 1 | `encoding` | `1 = gorilla`, `2 = raw` |
| `7` | 1 | `flags` | bit `0 = monotonic_ts`; bits `1..7` must be `0` |
| `8` | 4 | `count` | `1 .. max_gorilla_block_samples` |
| `12` | 2 | `restart_interval` | `1 .. max_gorilla_restart_interval` (`4096`) |
| `14` | 2 | `restart_count` | `0` for `.raw`; `ceil(count / restart_interval)` for `.gorilla` |
| `16` | 4 | `payload_bytes` | exact byte length after 44B header (`count * 16` for `.raw`) |
| `20` | 4 | `crc32c` | Castagnoli CRC32C over `[0..20]` + `[24..total_len]` |
| `24` | 8 | `first_ts_ns` | `timestamps_ns[0]` |
| `32` | 8 | `last_ts_ns` | `timestamps_ns[count - 1]` |
| `40` | 4 | `reserved` | `0` |

Under `.gorilla`, payload begins with `restart_count * 16` bytes of restart
entries `(seg_rel_byte_offset u32, seg_bit_len u32, seg_first_ts_ns i64)`
followed by byte-aligned segments (`val_0_bits u64` + delta-of-delta/XOR
bitstream with checked `i64` overflow escape tag `11111` + raw 64-bit `ts`).

### `TSMB` v2 Compressed Sample Block Payload (48-Byte Header + Body)
| Offset | Size | Field | Invariant |
|---|---|---|---|
| `0` | 4 | `magic` | `'TSMB'` |
| `4` | 2 | `version` | `u16(2)` |
| `6` | 1 | `flags` | bit `0 = uniform_meta`, bit `1 = unit_stride_seq`; bits `2..7` must be `0` |
| `7` | 1 | `reserved` | `0` |
| `8` | 4 | `sample_count` | `1 .. max_gorilla_block_samples` |
| `12` | 4 | `spool_max_records` | `0` standalone; positive matching `SpoolBlockConfig.max_records` in spool |
| `16` | 24 | `canonical_unit` | 8 `i8` dims + 8B `scale` + 8B `offset` (bit-exact validated) |
| `40` | 4 | `gorilla_bytes` | exact byte length of embedded `TSGB` v2 block |
| `44` | 4 | `crc32c` | Castagnoli CRC32C over `[0..44]` + `[48..total_len]` |

Body stores uniform (17B) or per-sample (`17 * N`B) sensor/channel/civil
timestamp metadata, unit-stride (8B) or per-sample (`8 * N`B) sequences,
2-bit packed qualities (`ceil(N / 4)`B with zero trailing pad bits), and the
embedded `TSGB` v2 block (every decoded value strictly verified finite).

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
pub const gorilla_block_magic = [u8(`T`), `S`, `G`, `B`]!
pub const gorilla_format_version = u16(2)
pub const gorilla_header_bytes = 44
pub const gorilla_restart_entry_bytes = 16
pub const max_gorilla_restart_interval = 4096
pub const max_gorilla_block_samples = 1_048_576
pub const spool_block_magic = [u8(`T`), `S`, `M`, `B`]!
pub const spool_block_format_version = u16(2)
pub const spool_block_header_bytes = 48

pub enum GorillaEncoding { unset, gorilla, raw }
pub enum GorillaFallbackPolicy { unset, auto_raw, force_gorilla, force_raw }

pub struct GorillaConfig {
pub:
	restart_interval int
	fallback_policy  GorillaFallbackPolicy
}
pub fn (c GorillaConfig) validate() !

pub struct GorillaBlockHeader {
pub:
	version          u16
	encoding         GorillaEncoding
	monotonic_ts     bool
	count            int
	restart_interval int
	restart_count    int
	payload_bytes    int
	crc32c           u32
	first_ts_ns      i64
	last_ts_ns       i64
}
pub struct GorillaEncodeResult {
pub:
	header        GorillaBlockHeader
	bytes_written int
}

pub struct GorillaBlock { ... }
pub fn (b &GorillaBlock) header() GorillaBlockHeader
pub fn (b &GorillaBlock) len() int
pub fn (b &GorillaBlock) bytes_view() !memory.View[u8]
pub fn (b &GorillaBlock) copy_into(mut dst []u8) !int
pub fn (mut b GorillaBlock) destroy()

pub struct GorillaDecodedBlock { ... }
pub fn (d &GorillaDecodedBlock) header() GorillaBlockHeader
pub fn (d &GorillaDecodedBlock) len() int
pub fn (d &GorillaDecodedBlock) timestamps_ns_view() !memory.View[i64]
pub fn (d &GorillaDecodedBlock) values_view() !memory.View[f64]
pub fn (mut d GorillaDecodedBlock) destroy()

pub fn gorilla_raw_block_bytes(count int) !int
pub fn gorilla_max_encoded_bytes(count int, cfg GorillaConfig) !int
pub fn encode_gorilla_block(timestamps_ns []i64, values []f64, cfg GorillaConfig) !GorillaBlock
pub fn encode_gorilla_block_into(timestamps_ns []i64, values []f64, cfg GorillaConfig, mut dst []u8) !GorillaEncodeResult
pub fn inspect_gorilla_block(raw []u8) !GorillaBlockHeader
pub fn decode_gorilla_block(raw []u8) !GorillaDecodedBlock
pub fn decode_gorilla_block_into(raw []u8, mut out_ts []i64, mut out_vals []f64) !GorillaBlockHeader
pub fn seek_gorilla_index_into(raw []u8, start_index int, mut out_ts []i64, mut out_vals []f64) !int
pub fn seek_gorilla_timestamp_into(raw []u8, min_ts_ns i64, mut out_ts []i64, mut out_vals []f64) !int

pub struct SampleBlock { ... }
pub fn (b &SampleBlock) len() int
pub fn (b &SampleBlock) at(index int) !Sample
pub fn (mut b SampleBlock) destroy()

pub struct EncodedSampleBlock { ... }
pub fn (b &EncodedSampleBlock) sample_count() int
pub fn (b &EncodedSampleBlock) len() int
pub fn (b &EncodedSampleBlock) crc32c() u32
pub fn (b &EncodedSampleBlock) gorilla_header() GorillaBlockHeader
pub fn (b &EncodedSampleBlock) bytes_view() !memory.View[u8]
pub fn (b &EncodedSampleBlock) copy_into(mut dst []u8) !int
pub fn (mut b EncodedSampleBlock) destroy()

pub fn encode_sample_block_v2(samples []Sample, canonical_unit units.Unit, cfg GorillaConfig) !EncodedSampleBlock
pub fn decode_sample_block(raw []u8, expected_unit units.Unit) !SampleBlock

pub fn min_block_spool_bytes(max_records int, max_block_bytes u64) !u64
pub struct SpoolBlockConfig {
pub:
	max_records       int
	max_block_samples int
	max_block_bytes   u64
	max_total_bytes   u64
	canonical_unit    units.Unit
	quality_policy    QualityPolicy
	loss_policy       LossPolicy
	durability        pages.DurabilityMode
	recovery          journal.RecoveryMode
	gorilla           GorillaConfig
}
pub fn (c SpoolBlockConfig) validate() !
pub fn open_block_spool_memory(cfg SpoolBlockConfig) !TelemetrySpool
pub fn open_block_spool_file(path string, cfg SpoolBlockConfig) !TelemetrySpool
pub fn open_block_spool_memory_from_bytes(raw []u8, cfg SpoolBlockConfig) !TelemetrySpool
pub fn (mut sp TelemetrySpool) append_block(samples []Sample) !SpoolMeta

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
	journal_seq     u64
	sample          Sample
	record_complete bool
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
