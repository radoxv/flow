# Ownership, Lifetime (`-gc none`), Concurrency, and Delivery — `radoxv/flow`

This document specifies memory ownership, resource lifetimes, thread safety,
delivery/durability honesty, and error atomicity for `radoxv/flow` under both
**V default GC** and **`-gc none`** (0 leaks and 0 ASan/UBSan findings via
`make lsan`, plus 0 data races via `make tsan`).

V does not provide static affine/move-only borrow checking or automatic RAII
destructors. `radoxv/flow` enforces deterministic lifecycle through explicit
single-owner contracts, ref-counted shared handles for concurrent channels
(`Channel[T]`), zero-leak eviction handoff (`SendResult[T].evicted`), zero-heap
hot-path values (`Sample`, `StatsAggregate`, `IntAggregate`, `WindowSpan`),
idempotent `close()`/`destroy()`, static-literal `StructuredError` returns, and
sanitizer-verified tests.

---

## 1. Dual-Mode Ownership Matrix (GC Default & `-gc none`)

| Category | Public types | Cleanup under `-gc none` | Copy rule |
|---|---|---|---|
| **Value (0 heap)** | `BackpressurePolicy`, `SendStatus`, `TryRecvStatus`, `DeliveryMode`, `ChannelConfig`, `ChannelStats`, `BatchConfig`, `PipelineConfig`, `PipelineReport`, `PumpConfig`, `PumpReport`, `DrainConfig`, `DrainReport`, `CheckpointMeta`, `SourceRef[T]`, `StageRef[T]`, `BatchSinkRef[T]`, `ItemSinkRef[T]`, `SliceSource[T]`, `WindowKind`, `ClockDomain`, `LatePolicy`, `WatermarkOrderPolicy`, `AcceptStatus`, `WindowSpan`, `WatermarkConfig`, `WatermarkReading`, `WindowConfig`, `WindowStats`, `StatsAggregate`, `IntAggregate`, `SwagConfig`, `DabaLiteConfig`, `FibaConfig`, `FibaEntry[T]`, `WindowResult`, `LateEvent`, `SampleQuality`, `QualityPolicy`, `LossPolicy`, `SpoolAppendStatus`, `Sample`, `SampleBatchConfig`, `SensorRef`, `SliceSensor`, `SensorReadReport`, `SpoolConfig`, `SpoolBlockConfig`, `SpoolMeta`, `SpoolStats`, `SpooledSample`, `GorillaEncoding`, `GorillaFallbackPolicy`, `GorillaConfig`, `GorillaBlockHeader`, `GorillaEncodeResult`, `TelemetryWindowConfig`, `TelemetryWindowResult`, `TelemetryLateEvent`, `TelemetryBatchReport`, `TelemetryWindowStats` | None (if `T` in `SendResult[T]` / `TryRecvResult[T]` is heap-owning, caller owns `evicted`/`value` and must free/destroy it!) | Freely copyable (`*Ref` handles borrow `user_data`; backing state must outlive the handle) |
| **Non-owning view (0 heap, borrowed)** | `Batch[T].view()`, `Checkpoint.pipeline_id_view()`, `Checkpoint.state_view()`, `SampleBatch.values_view()` / `timestamps_ns_view()` / `sensor_ids_view()` / `qualities_view()`, `GorillaBlock.bytes_view()`, `EncodedSampleBlock.bytes_view()`, `GorillaDecodedBlock.timestamps_ns_view()` / `values_view()` | **Never free/destroy** | Valid only while owning container is alive and not cleared, mutated in capacity, or destroyed |
| **Single-owner heap container / resource** | `Batch[T]`, `CheckpointStore`, `Checkpoint`, `WatermarkTracker`, `WindowEngine`, `WindowBatch`, `LateEventBatch`, `Swag[T]` / `DabaLite[T]` / `Fiba[T]` (trivially-copyable heap-free `T` only), `SampleBatch`, `GorillaBlock`, `EncodedSampleBlock`, `GorillaDecodedBlock`, `SampleBlock`, `TelemetrySpool`, `SpoolCursor`, `TelemetryWindow`, `TelemetryWindowBatch`, `TelemetryLateEventBatch` | Call `destroy()` (and `close()` first on `CheckpointStore`/`TelemetrySpool` if you need to observe OS close errors) idempotently under `-gc none` | **Single owner only:** do not destroy shallow struct copies |
| **Ref-counted concurrent handle** | `flow.Channel[T]` | Call `destroy()` on every owned handle. Final handle destruction closes the channel, frees the backing `collections.queue.Ring[T]`, and destroys the internal mutex | **Single owner per handle:** use `clone_handle()` before cross-thread handoff while the source handle is live; never destroy shallow struct copies |

---

## 2. Channel Eviction, Pump Disposal & Drain Ownership (`-gc none`)

1. **`BackpressurePolicy.drop_oldest`:** when `Channel[T].send(mut ctx, value)`
   evicts the oldest item to admit `value`, the evicted item is returned in
   `SendResult[T]{ status: .dropped_oldest, has_evicted: true, evicted: old }`.
   For heap-owning `T`, callers MUST destroy or recycle `res.evicted`.
2. **`BackpressurePolicy.drop_newest` and `.fail_fast`:** `value` is NOT stored
   in the channel; caller retains ownership of `value`.
3. **Closing a non-empty `Channel[T]`:** `close()` rejects new sends with
   `err_closed` while leaving already-queued items drainable in FIFO order via
   `recv` / `try_recv`. When `T` owns heap resources, drain the channel to EOS
   before destroying the final handle so queued elements are released cleanly.
   Destroying a single handle does NOT substitute for `close()` while another
   cloned handle waits; follow `close()` -> drain/join worker threads ->
   `destroy()` every cloned handle. Never race `destroy()` against
   `clone_handle()` or an operation on the **same** handle.
4. **Element ownership in `pump_to_channel`, `run_batch_pipeline`, and `Batch[T]`:**
   `Channel[T]` and `Batch[T]` manage their own backing storage (`Ring[T]` /
   `memory.Buffer[T]`), not element destructors. For heap-owning `T`, callers
   must either supply an explicit `DropFn[T]` disposer in `PumpConfig` /
   `PipelineConfig` (invoked on filtered items, `.drop_newest` rejections,
   `.drop_oldest` evictions, and pulled in-hand items on send/stage failure) or
   use non-owning/zero-heap value types (such as `telemetry.Sample`).
   When a `StageFn[T]` transforms an input item and returns `(out, true)`, the
   stage itself owns the transition (if it constructs a distinct heap-backed
   replacement `out`, the stage must free the replaced input; if it passes the
   same allocation through, ownership transfers to `out`). When a stage returns
   `(out, false)` or fails with an error, the pipeline runner invokes `drop_fn`
   on the discarded item. `SliceSource[T]` borrows BOTH its own struct address
   AND its underlying `items []T` backing slice for the entire pipeline
   duration.
5. **Deadline polling backend:** blocking `Channel[T]` waits use V's portable
   `sync.Semaphore.timed_wait` with bounded 20 ms slices and recheck
   `base.context.Context` monotonically on each wake; on POSIX systems where
   `sem_timedwait` uses `CLOCK_REALTIME`, a backward system wall-clock jump can
   extend a single 20 ms slice until the next channel event or cancellation.

---

## 3. Callback & Borrowed Context Lifetimes

- `SourceRef[T]`, `StageRef[T]`, `BatchSinkRef[T]`, `ItemSinkRef[T]`, and
  `SensorRef` pair a plain function pointer with a borrowed `voidptr`
  (`user_data`) — avoiding V interface boxing (`mem-interface-box-leak`).
- The backing state referenced by `user_data` (e.g., `SliceSource[T]`,
  `SliceSensor`, custom adapters) MUST remain pinned at a stable address for
  the entire duration of pipeline/sensor calls.
- When using `base.clock.ManualClock` with `base.context.Context`, follow
  `base.clock`'s rule: destroy all derived contexts before destroying the
  `ManualClock`. Note that `base.context` deadlines are evaluated cooperatively
  on bounded wait intervals; `ManualClock.advance()` does not send an async OS
  wakeup signal.

---

## 4. Thread Safety & Concurrency Matrix

| Type | Concurrency contract | TSan target |
|---|---|---|
| `flow.Channel[T]` (via `clone_handle()`) | Thread-safe (`&sync.Mutex` + cooperative semaphore waiters with predicate recheck under lock, cancellation wakeup handoff, close broadcast, and `reg.close()` quiescence before waiter teardown); multiple concurrent producers and consumers linearize on FIFO order and conservation counters. `try_send`/`try_recv` never wait for channel capacity/items (they acquire the internal mutex only; not lock-free) | `flow_test.v`, `flow_laws_test.v` |
| `pump_to_channel` / `drain_channel_to_sink` | Safe to run concurrently on separate OS threads or `tasks` workers when sharing a `Channel[T]` via `clone_handle()` | `flow_test.v`, `flow_laws_test.v` |
| `Batch[T]`, `CheckpointStore`, `Checkpoint`, `WatermarkTracker`, `WindowEngine`, `Swag[T]`, `DabaLite[T]`, `Fiba[T]`, `SampleBatch`, `GorillaBlock`, `EncodedSampleBlock`, `GorillaDecodedBlock`, `SampleBlock`, `TelemetrySpool`, `SpoolCursor`, `TelemetryWindow`, `SliceSource[T]`, `SliceSensor` | Single-owner / externally synchronized. File-backed `CheckpointStore` and `TelemetrySpool` require a single writer per backing file path | N/A (single-owner) |

---

## 5. Honest Delivery, Durability & Timing Matrix

### A. Delivery Semantics (`flow.DeliveryMode`)

| `DeliveryMode` | Ordering relative to sink delivery (`run_checkpointed_batch`) | Crash before checkpoint barrier | Crash after checkpoint barrier, before sink finishes | Duplicate risk | Data-loss risk |
|---|---|---|---|---|---|
| `.unset` | Rejected (`err_invalid_config`) | N/A | N/A | N/A | N/A |
| `.at_most_once` | Checkpoint `save()` **+ `sync()`** (when `!meta.synced`) completes **before** first `sink.write` | Replays batch (sink never called) | Skips batch on resume | None from `flow` **once OS durability barrier holds** (`.fsync_data`/`.fsync_full`; under `.memory_only`, ordering is process-local only) | **Yes** (in-flight batch lost on crash between checkpoint barrier and sink completion) |
| `.at_least_once` | Entire batch acknowledged by `sink.write` (prefix retry via `Batch.drop_front`) **before** checkpoint `save()` | Replays batch on resume (sink may have already persisted part/all) | Resumes cleanly past batch | **Yes** (requires idempotent sink or external dedup) | None once source is replayable and checkpoint is durable |

> `flow` intentionally does **not** expose an `.exactly_once` mode. End-to-end
> exactly-once requires external transactional sink coordination (e.g.
> two-phase commit or atomic offset+output storage in the sink) outside `flow`.

### B. Persistence Barriers, Counter Durability & Crash Fencing

`CheckpointStore` and `TelemetrySpool` delegate persistence to `storage.journal`:
- `.memory_only`: in-memory byte buffer (for simulation and crash-replay tests).
- `.buffered_write`: OS write to page cache (`synced == false` until `sync()`).
- `.fsync_data` / `.fsync_full`: OS flush barrier (`fdatasync`/`fsync` or
  `FlushFileBuffers`, plus POSIX parent-dir `fsync` on `.fsync_full`). OS
  flush barriers cannot protect against storage hardware with volatile
  write-back caches that ignore flush commands.
- **I/O failure fencing:** if an underlying OS write or `sync()` fails mid-op,
  `storage.journal` fences the handle (`err_io_failed`); callers must treat the
  in-flight I/O outcome as uncertain, close the store/spool, and reopen to
  recover the verified persisted prefix.
- **Spool counter persistence classification:**
  - *Durable at append:* sample records (`TSMP`) written to `storage.journal`
    (subject to `DurabilityMode`).
  - *Durable at explicit compaction / `.drop_oldest` commit point (`TSPM`
    snapshot):* `floor_seq`, `acked_seq`, `dropped_oldest`, `dropped_newest`,
    `acked_compacted`, and `canonical_unit` binding. Note that `.drop_newest`
    intentionally writes 0 bytes when the spool is full; `dropped_newest` and
    `ack_up_to` are persisted into `TSPM` on the next `compact_acked()` or
    `.drop_oldest` commit point.
  - *Process-local only (reset to 0 on reopen):* `filtered_quality`,
    `rejected_full`, and cumulative session `offered` / `appended` counters.

### C. Timing & Real-Time Boundary

`flow.window` and `flow.telemetry` separate deterministic event/manual clock
domains from wall-clock jitter. Neither module provides hard real-time bounds,
WCET guarantees, or functional-safety certification.

---

## 6. Error Atomicity Matrix

| Module | Operations | State guaranteed on error |
|---|---|---|
| `flow` | `Channel.send` (`.fail_fast`/closed/canceled), `Channel.try_send`, `Batch.push`/`drop_front`/`copy_into`, `CheckpointStore.save`/`compact` | Ring contents and `current_len` stay unchanged on channel rejection (terminal diagnostic counters `offered`, `rejected_full`, `canceled_sends`, `closed_sends` record the outcome so conservation holds); batch contents stay unchanged on `push`/`copy_into` error; `Batch` retains exact unwritten suffix on sink error after partial writes; checkpoint store state stays unchanged on preflight/conflict rejection (OS I/O faults fence pending reopen) |
| `flow.window` | `WatermarkTracker.observe*`/`advance_source_ns`, `WindowEngine.accept*`/`advance_watermark`, `StatsAggregate.add`/`merge`, `IntAggregate.add`/`merge`, `Swag.push`/`pop`/`query`, `DabaLite.push`/`pop`/`query`, `Fiba.insert`/`pop_oldest`/`evict_*`/`query*` | Watermarks (including min-segment tree and active counters), active windows (including hash index and free-slot bitmap), side-output buffer, aggregates, `Swag[T]` stacks, `DabaLite[T]` rings, and `Fiba[T]` B+-tree/spines remain unchanged on regression, `.fail` late data, NaN rejection, overflow, empty query/pop, missing key, or capacity exhaustion (prepare-before-commit on `advance_watermark`) |
| `flow.telemetry` | `Sample.validate`/`convert`, `SampleBatch.push`, `TelemetrySpool.append`/`append_block`/`ack_up_to`/`compact_acked`, `encode_gorilla_block*`/`decode_gorilla_block*`, `encode_sample_block_v2`/`decode_sample_block`, `TelemetryWindow.accept_sample`/`accept_batch` | Columns, spool records (`TSMP` v1 and `TSMB` v2), `acked_seq`, and active windows remain unchanged on dimension mismatch, invalid sample, `.fail_fast` full (recording diagnostic `offered`/`rejected_full`), corrupt CRC32C/payload, or late-sample `.fail` rejection; `.drop_oldest` appends the new record before committing `TSPM(floor_seq)` and compacting so a failed append never loses an existing unacknowledged record |

---

## 7. V 0.5.3 `-gc none` & `vlint` v2 Invariants

1. No fixed-size array fields in generic structs (`ChannelState[T]`, `Batch[T]`).
2. Zero V interface boxing (`mem-interface-box-leak`); use typed callback structs.
3. Always release caught `IError` with `base.errors.destroy_error(err)` (`mem-or-err-leak`), and avoid `_ := fallible() or { ... }` (`mem-or-discard-codegen-bug`).
4. Isolate narrow-scalar Result unwraps from functions owning stack structs (`mem-narrow-result-leak`).
5. Never grow plain slices past `cap` via uncapped `<<` (`mem-append-uncapped-alloc`); pre-size or use `memory.Buffer` / explicit reallocation freeing the old backing array.
6. `vlint.toml` enforces all 68 schema v2 rules (`gc_none = true`, `v_version = "0.5.3"`) with 0 errors and 0 warnings (`make lint`).
