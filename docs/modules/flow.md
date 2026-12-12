# Module `flow` (root: `flow.v`, `channel.v`, `pipeline.v`, `checkpoint.v`)

- **Import:** `import flow`
- **V6 Atlas Surface:** `flow` (P1)
- **DAG Layer:** Layer 0 (zero internal `flow.*` imports)
- **External Runtime Imports:** `base.errors`, `base.context`, `base.resources`, `memory`, `collections.queue`, `collections.hash`, `tasks.byteio`, `storage.journal`, `storage.pages`, `sync`, `time`
- **DRIFT Contract:** [`.drift/contracts/flow-core.toml`](../../.drift/contracts/flow-core.toml)

## 1. Responsibilities

1. **Bounded Concurrent Backpressure Channel (`Channel[T]`):** thread-safe,
   ref-counted MPMC FIFO channel over `collections.queue.Ring[T]` enforcing
   explicit `BackpressurePolicy` (`.block`, `.drop_newest`, `.drop_oldest`,
   `.fail_fast`), cooperative `base.context.Context` cancellation/deadlines
   (with predicate recheck under lock, wakeup handoff on cancellation, close
   broadcast, and `reg.close()` quiescence before waiter teardown), zero-leak
   evicted-item return in `SendResult[T]`, clean EOS `(T{}, false)` after
   close-and-drain, and exact conservation statistics (`ChannelStats`:
   `offered == enqueued + dropped_newest + rejected_full + canceled_sends +
   closed_sends`, `enqueued == dequeued + dropped_oldest + u64(current_len)`).
2. **Bounded Typed Batch (`Batch[T]`):** single-owner fixed-capacity batch over
   `memory.Buffer[T]` with optional `base.resources.Budget`, non-owning
   `memory.View[T]`, in-place prefix consumption (`drop_front`), zero-alloc
   `copy_into`, and explicit batch sequence number.
3. **Zero-Boxing Pull/Push Pipelines:** `SourceRef[T]`, `StageRef[T]`,
   `BatchSinkRef[T]`, `ItemSinkRef[T]`, and `SliceSource[T]` compose into
   single-threaded fused `run_batch_pipeline` (zero hidden threads, declared
   FIFO order, pre-entry flush of any retained non-empty `Batch[T]` so retrying
   after sink errors never loses items, prefix-acknowledgement sink retry loop,
   logical-batch `max_batches` / `batches_flushed` accounting, and optional
   `DropFn[T]` disposer) or explicit channel bridges (`pump_to_channel`,
   `drain_channel_to_sink`) with exact conservation reports.
4. **Honest Checkpointing (`CheckpointStore`):** `FCKP`-framed checkpoints
   persisted in `storage.journal` (unconditional Castagnoli CRC32C) with
   explicit `DeliveryMode` (`.at_most_once` / `.at_least_once`), steady-state
   reserved compaction headroom (`min_checkpoint_store_bytes = 184 + 3 * max_fckp`,
   `max_total_bytes <= max_int`), strict monotonic `epoch` and non-decreasing
   `source_offset`, pipeline ID binding, crash-safe baseline-plus-suffix
   recovery (handling crashes between `snapshot` and `compact_before`),
   explicit `sync()` error fencing, normal cold-start absence
   `latest() !(Checkpoint, bool)`, net reclamation from `compact()`,
   `tasks.byteio` export, and `run_checkpointed_batch` (which forces `sync()`
   before sink write under `.at_most_once`, and preflights save invariants
   before draining the batch then persists after full acknowledgement under
   `.at_least_once`).

## 2. On-Disk Checkpoint Payload Format (`FCKP`, Little-Endian)

Stored as payload bytes inside `storage.journal` (`JRHD`/`JRNL` CRC32C frames):

| Offset | Size | Field | Invariant |
|---|---|---|---|
| `0` | 4 | `magic` | `'FCKP'` |
| `4` | 2 | `version` | `u16(1)` |
| `6` | 1 | `delivery` | `1 = at_most_once`, `2 = at_least_once` |
| `7` | 1 | `flags` | bit `0` = `has_watermark`; bits `1..7` must be `0` |
| `8` | 8 | `epoch` | strictly monotonic `>= 1` |
| `16` | 8 | `source_offset` | non-decreasing `u64` |
| `24` | 8 | `watermark_ns` | `i64` UTC ns (`0` when `has_watermark == false`) |
| `32` | 2 | `pipeline_id_len` | `1..256` |
| `34` | 4 | `state_len` | `0..max_state_bytes` |
| `38` | `pipeline_id_len` | `pipeline_id` | must match `CheckpointStoreConfig.pipeline_id` |
| `38 + pipeline_id_len` | `state_len` | `state` | opaque caller checkpoint state bytes |

## 3. Error Codes (`50000..50099`)

| Constant | Code | `base.errors.Code` | Condition |
|---|---:|---|---|
| `err_invalid_config` | `50001` | `.invalid_input` | `.unset` policy, capacity <= 0, invalid limits or pipeline ID |
| `err_uninitialized` | `50002` | `.invalid_input` | Operation on zero-value struct |
| `err_closed` | `50003` | `.closed` | Send to closed channel or op on closed checkpoint store |
| `err_full` | `50004` | `.limit_exceeded` | Full channel under `.fail_fast` or full `Batch[T]` |
| `err_canceled` | `50005` | `.canceled` | `base.context.Context` canceled |
| `err_deadline_exceeded` | `50006` | `.timeout` | `base.context.Context` deadline exceeded |
| `err_invalid_context` | `50007` | `.invalid_input` | Uninitialized `base.context.Context` |
| `err_invalid_input` | `50008` | `.invalid_input` | Nil callback, out-of-bounds index, or invalid offset |
| `err_limit_exceeded` | `50009` | `.limit_exceeded` | Budget, `max_state_bytes`, or reserved `max_total_bytes` headroom exceeded |
| `err_corrupt_checkpoint` | `50010` | `.corrupt` | Corrupt `FCKP` frame or `storage.journal` CRC/truncation error |
| `err_checkpoint_conflict` | `50012` | `.conflict` | Non-monotonic `epoch`, regressive `source_offset`, or `pipeline_id`/`delivery` mismatch |
| `err_io_failed` | `50013` | `.unavailable` | Underlying journal I/O or sync failure (fences store pending reopen) |
| `err_overflow` | `50014` | `.invalid_input` | Arithmetic or capacity overflow |
| `err_context_callbacks_full` | `50015` | `.limit_exceeded` | Context callback capacity exhausted while blocking |
| `err_zero_progress` | `50016` | `.unavailable` | `BatchSinkRef.write` returned `<= 0` or `> batch.len()` on non-empty batch |

## 4. Public API Surface

```v
pub const version = '0.1.2'
pub const checkpoint_magic = [u8(`F`), `C`, `K`, `P`]!
pub const checkpoint_format_version = u16(1)
pub const checkpoint_header_bytes = 38
pub const max_pipeline_id_bytes = 256

pub enum BackpressurePolicy { unset, block, drop_newest, drop_oldest, fail_fast }
pub enum SendStatus { unset, accepted, dropped_newest, dropped_oldest }
pub enum TryRecvStatus { unset, item, empty, closed }
pub enum DeliveryMode { unset, at_most_once, at_least_once }

pub struct ChannelConfig {
pub:
	capacity      int
	backpressure  BackpressurePolicy
	zero_on_clear bool
}
pub fn (c ChannelConfig) validate() !

pub struct SendResult[T] {
pub:
	status      SendStatus
	has_evicted bool
	evicted     T
}
pub struct TryRecvResult[T] {
pub:
	status TryRecvStatus
	value  T
}
pub struct ChannelStats {
pub:
	offered        u64
	enqueued       u64
	dequeued       u64
	dropped_newest u64
	dropped_oldest u64
	rejected_full  u64
	canceled_sends u64
	closed_sends   u64
	blocked_sends  u64
	high_water     int
	current_len    int
	capacity       int
	closed         bool
}

pub struct Channel[T] { ... }
pub fn new_channel[T](cfg ChannelConfig) !Channel[T]
pub fn (ch &Channel[T]) clone_handle() !Channel[T]
pub fn (mut ch Channel[T]) send(mut ctx bctx.Context, value T) !SendResult[T]
pub fn (mut ch Channel[T]) try_send(value T) !bool
pub fn (mut ch Channel[T]) recv(mut ctx bctx.Context) !(T, bool)
pub fn (mut ch Channel[T]) try_recv() !TryRecvResult[T]
pub fn (mut ch Channel[T]) close()
pub fn (ch &Channel[T]) len() int
pub fn (ch &Channel[T]) cap() int
pub fn (ch &Channel[T]) is_closed() bool
pub fn (ch &Channel[T]) stats() ChannelStats
pub fn (mut ch Channel[T]) destroy()

pub struct BatchConfig {
pub:
	capacity      int
	zero_on_clear bool
}
pub fn (c BatchConfig) validate() !

pub struct Batch[T] { ... }
pub fn new_batch[T](cfg BatchConfig) !Batch[T]
pub fn new_batch_with_budget[T](cfg BatchConfig, mut budget resources.Budget) !Batch[T]
pub fn (mut b Batch[T]) push(item T) !
pub fn (mut b Batch[T]) try_push(item T) !bool
pub fn (b &Batch[T]) at(index int) !T
pub fn (mut b Batch[T]) set(index int, item T) !
pub fn (mut b Batch[T]) drop_front(n int) !
pub fn (b &Batch[T]) view() !memory.View[T]
pub fn (b &Batch[T]) copy_into(mut dst Batch[T]) !int
pub fn (b &Batch[T]) seq() u64
pub fn (mut b Batch[T]) set_seq(seq u64) !
pub fn (b &Batch[T]) len() int
pub fn (b &Batch[T]) cap() int
pub fn (b &Batch[T]) is_empty() bool
pub fn (b &Batch[T]) is_full() bool
pub fn (b &Batch[T]) is_initialized() bool
pub fn (mut b Batch[T]) clear()
pub fn (mut b Batch[T]) destroy()

pub type SourceFn[T] = fn (mut bctx.Context, voidptr) !(T, bool)
pub type StageFn[T] = fn (mut bctx.Context, T, voidptr) !(T, bool)
pub type BatchSinkFn[T] = fn (mut bctx.Context, &Batch[T], voidptr) !int
pub type ItemSinkFn[T] = fn (mut bctx.Context, T, voidptr) !
pub type DropFn[T] = fn (T, voidptr)

pub struct SourceRef[T] { ... }
pub fn new_source_ref[T](next_fn SourceFn[T], user_data voidptr) !SourceRef[T]
pub fn (s SourceRef[T]) next(mut ctx bctx.Context) !(T, bool)

pub struct StageRef[T] { ... }
pub fn new_stage_ref[T](stage_fn StageFn[T], user_data voidptr) !StageRef[T]
pub fn (s StageRef[T]) process(mut ctx bctx.Context, item T) !(T, bool)

pub struct BatchSinkRef[T] { ... }
pub fn new_batch_sink_ref[T](write_fn BatchSinkFn[T], user_data voidptr) !BatchSinkRef[T]
pub fn (s BatchSinkRef[T]) write(mut ctx bctx.Context, batch &Batch[T]) !int

pub struct ItemSinkRef[T] { ... }
pub fn new_item_sink_ref[T](send_fn ItemSinkFn[T], user_data voidptr) !ItemSinkRef[T]
pub fn (s ItemSinkRef[T]) send(mut ctx bctx.Context, item T) !

pub struct SliceSource[T] { ... }
pub fn new_slice_source[T](items []T, start_offset u64) !SliceSource[T]
pub fn (mut s SliceSource[T]) as_source_ref() SourceRef[T]
pub fn (s &SliceSource[T]) offset() u64
pub fn (s &SliceSource[T]) remaining() int

pub struct PipelineConfig[T] {
pub:
	max_items      resources.Limit
	drop_fn        DropFn[T] = unsafe { nil }
	drop_user_data voidptr
}
pub struct PipelineReport {
pub:
	items_read      u64
	items_filtered  u64
	items_emitted   u64
	items_written   u64
	batches_flushed u64
	reached_eof     bool
}
pub fn run_batch_pipeline[T](mut ctx bctx.Context, src SourceRef[T], stages []StageRef[T], mut batch Batch[T], sink BatchSinkRef[T], cfg PipelineConfig[T]) !PipelineReport

pub struct PumpConfig[T] {
pub:
	max_items      resources.Limit
	close_on_eof   bool
	drop_fn        DropFn[T] = unsafe { nil }
	drop_user_data voidptr
}
pub struct PumpReport {
pub:
	items_read     u64
	items_filtered u64
	items_sent     u64
	dropped_newest u64
	dropped_oldest u64
	reached_eof    bool
}
pub fn pump_to_channel[T](mut ctx bctx.Context, src SourceRef[T], stages []StageRef[T], mut ch Channel[T], cfg PumpConfig[T]) !PumpReport

pub struct DrainConfig { pub: max_batches resources.Limit }
pub struct DrainReport {
pub:
	items_received  u64
	items_written   u64
	batches_flushed u64
	reached_eof     bool
}
pub fn drain_channel_to_sink[T](mut ctx bctx.Context, mut ch Channel[T], mut batch Batch[T], sink BatchSinkRef[T], cfg DrainConfig) !DrainReport

pub fn min_checkpoint_store_bytes(pipeline_id_len int, max_state_bytes u64) !u64

pub struct CheckpointStoreConfig {
pub:
	pipeline_id     string
	delivery        DeliveryMode
	durability      pages.DurabilityMode
	recovery        journal.RecoveryMode
	max_state_bytes u64
	max_total_bytes u64
}
pub fn (c CheckpointStoreConfig) validate() !

pub struct CheckpointMeta {
pub:
	seq           u64
	epoch         u64
	source_offset u64
	watermark_ns  i64
	has_watermark bool
	delivery      DeliveryMode
	synced        bool
}

pub struct Checkpoint { ... }
pub fn (c &Checkpoint) seq() u64
pub fn (c &Checkpoint) epoch() u64
pub fn (c &Checkpoint) source_offset() u64
pub fn (c &Checkpoint) watermark_ns() i64
pub fn (c &Checkpoint) has_watermark() bool
pub fn (c &Checkpoint) delivery() DeliveryMode
pub fn (c &Checkpoint) pipeline_id_view() string
pub fn (c &Checkpoint) state_view() []u8
pub fn (mut c Checkpoint) destroy()

pub struct CheckpointStore { ... }
pub fn open_checkpoint_store_memory(cfg CheckpointStoreConfig) !CheckpointStore
pub fn open_checkpoint_store_file(path string, cfg CheckpointStoreConfig) !CheckpointStore
pub fn open_checkpoint_store_memory_from_bytes(raw []u8, cfg CheckpointStoreConfig) !CheckpointStore
pub fn (mut s CheckpointStore) save(ctx &bctx.Context, epoch u64, source_offset u64, watermark_ns i64, has_watermark bool, state []u8) !CheckpointMeta
pub fn (mut s CheckpointStore) sync() !
pub fn (s &CheckpointStore) latest() !(Checkpoint, bool)
pub fn (mut s CheckpointStore) compact() !u64
pub fn (s &CheckpointStore) copy_raw_bytes_into(mut dst []u8) !int
pub fn (mut s CheckpointStore) export_to(ctx &bctx.Context, writer byteio.WriterRef) !u64
pub fn (s &CheckpointStore) last_epoch() u64
pub fn (s &CheckpointStore) synced_epoch() u64
pub fn (s &CheckpointStore) last_offset() u64
pub fn (s &CheckpointStore) checkpoint_count() u64
pub fn (s &CheckpointStore) size_bytes() u64
pub fn (s &CheckpointStore) delivery_mode() DeliveryMode
pub fn (s &CheckpointStore) recovery_report() journal.RecoveryReport
pub fn (mut s CheckpointStore) close() !
pub fn (mut s CheckpointStore) destroy()

pub fn run_checkpointed_batch[T](mut ctx bctx.Context, mut batch Batch[T], sink BatchSinkRef[T], mut store CheckpointStore, epoch u64, next_offset u64, watermark_ns i64, has_watermark bool, state []u8) !CheckpointMeta
```

`CheckpointStore.export_to` returns caller writer errors unchanged and maps
context cancellation to `flow.err_canceled`.
