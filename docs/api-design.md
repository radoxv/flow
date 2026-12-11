# API Design Guidelines — `radoxv/flow`

Concise design rules and review checklist for public APIs in `radoxv/flow`,
aligned with **V Design Standard 0.2**. Approved behavioural guarantees live in
`.drift/contracts/flow-*.toml`; this document governs naming, error contracts,
policies, and evolution.

## 1. Core Principles

1. **Native first & ecosystem reuse.** Prefer V's native `[]T`, `string`, `?T`,
   `!T`, `IError`, `time.Duration`, and published upstream primitives
   (`base.errors`, `base.context`, `base.clock`, `base.resources`, `memory`,
   `kernels.stats`, `kernels.units`, `collections.queue.Ring`, `tasks.byteio`,
   `storage.journal`, `storage.pages.DurabilityMode`) over parallel types.
2. **Concrete types before interfaces.** Prefer concrete structs and
   zero-boxing callback handles (`SourceRef[T]`, `StageRef[T]`,
   `BatchSinkRef[T]`, `ItemSinkRef[T]`, `SensorRef`) over boxed V interfaces
   that leak via `memdup` under `-gc none`.
3. **Mechanism over policy.** Never embed hidden defaults. Callers must supply
   `BackpressurePolicy`, `DeliveryMode`, `storage.pages.DurabilityMode`,
   `storage.journal.RecoveryMode`, `WindowKind`, `ClockDomain`, `LatePolicy`,
   `WatermarkOrderPolicy`, `kernels.NanPolicy`, `SampleQuality`,
   `QualityPolicy`, `LossPolicy`, capacities, and bounds explicitly. Zero
   values and `.unset` enums fail closed.
4. **One wrapper per signature — explicit fallible pull/cursors.** Never invent
   `!?T`. Fallible pull sources (`SourceRef.next`, `SensorRef.read`), stream
   receives (`Channel.recv`), and journal cursors (`SpoolCursor.next`) return
   `!(Item, bool)` where `false` means **normal end-of-stream (EOS)** and
   errors (`err_canceled`, `err_corrupt_*`, `err_io_failed`, `err_closed`) are
   never masqueraded as EOS. Multi-outcome non-blocking operations return a
   concrete status struct (`TryRecvResult[T]`, `SendResult[T]`, `SpoolMeta`).
5. **Processing separated from transport.** `flow` owns dataflow, windowing,
   checkpointing, and offline telemetry spooling; network protocol drivers
   remain outside this repository.
6. **Honest delivery, durability & timing semantics.** Expose only
   `.at_most_once` and `.at_least_once` checkpointing (never promise
   end-to-end "exactly-once"), report `synced bool` honestly from
   `storage.journal`, and make zero hard real-time claims.
7. **Error atomicity.** A failing call leaves observable channel, batch,
   checkpoint, watermark, window, and spool state unchanged (except explicit
   rejection counters such as `rejected_full` / `late_failed`).
8. **Minimal acyclic dependencies.** Depend directly ONLY on `radoxv/base`,
   `radoxv/memory`, `radoxv/kernels`, `radoxv/collections`, `radoxv/tasks`,
   `radoxv/storage`, and audited V 0.5.3 `vlib`, verified by
   `python3 tools/check_imports.py`.

## 2. Public Naming Dictionary

Use English identifiers: `snake_case` for functions/fields and `PascalCase` for
types. Avoid vague suffixes (`Manager`, `Helper`, `Service`, `Base`, `Impl`).

| Verb / Name | Meaning in `radoxv/flow` | Avoid using for |
| --- | --- | --- |
| `new_*` | Construct an in-memory bounded structure (`new_channel`, `new_batch`, `new_window_engine`, `new_sample_batch`) | Opening files or spawning hidden threads |
| `open_*_memory` / `open_*_file` | Open a `storage.journal`-backed `CheckpointStore` or `TelemetrySpool` | Pure value construction |
| `send` / `recv` | Policy-governed bounded channel send / blocking cooperative stream receive | Unbounded queues or silent blocking without context |
| `try_send` / `try_recv` | Strictly non-blocking channel attempt (zero waiting) | Blocking or policy eviction |
| `push` / `clear` / `copy_into` | Bounded batch append, capacity-retaining reset, zero-alloc copy into caller destination | Unbounded growth |
| `next` / `read` / `write` | Fallible pull (`!(T, bool)`), sensor pull, bounded batch sink write (`!int`) | Hiding errors as EOS |
| `run_*` / `pump_*` / `drain_*` | Explicit execution over caller-supplied thread and context (zero hidden threads) | Implicit background daemons |
| `save` / `sync` / `latest` / `compact` | Persist checkpoint, flush OS barrier, load latest verified checkpoint, reclaim superseded history | Implicit `fsync` on `save` under `.buffered_write` |
| `observe` / `advance_watermark` | Feed timestamp into monotonic watermark tracker / advance window watermark and emit closed windows | Non-monotonic silent rewind |
| `accept*` / `flush_all` / `drain_side_output` | Incorporate event into windows obeying `LatePolicy`, emit remaining windows at EOS, drain captured late events | Silently dropping late events without counter/policy |
| `validate` / `convert` | Verify sample invariants without mutation / convert dimensional `Quantity` into compatible `Unit` | Mutating or ignoring invalid units |
| `append` / `ack_up_to` / `compact_acked` / `replay_unacked` | Offline spool append obeying `LossPolicy`, acknowledge delivered sequence, compact acknowledged prefix, cursor replay | Unacknowledged silent data loss |
| `close` / `destroy` | Monotonic idempotent teardown releasing OS descriptors and heap memory under `-gc none` | Destroying shallow copies |

## 3. Absence, Errors, and Codes

- Use `?T` ONLY for pure non-fallible absence (`WatermarkTracker.current() ?i64`,
  `WindowEngine.watermark() ?i64`).
- Use `!T` with disjoint local codes (`50000..50299`) paired with canonical
  `base.errors.Code` categories via `errors.new_literal(...)` for every
  fallible operation.
- Control flow and tests must discriminate on `errors.code_of(err)` and
  `errors.category_of(err)`, never by parsing diagnostic strings.

## 4. API Review Checklist

- [ ] Native V/`vlib` and Phase-01/02/03 ecosystem primitives reused before adding new types.
- [ ] Every policy enum has `.unset` as zero value and fails closed; every config validates bounds before allocating.
- [ ] Fallible pulls/cursors use `!(T, bool)` and never conflate errors with EOS.
- [ ] Delivery (`.at_most_once`/`.at_least_once`), durability (`save != fsync`), and non-real-time limits are stated honestly.
- [ ] Ownership, `.drop_oldest` eviction handoff, concurrency, and idempotent `close()`/`destroy()` pass `make lsan` (0 leaks), `make tsan` (0 races), and `make lint` (0 diagnostics).
- [ ] Import DAG stays strictly acyclic (`make check-imports`) with zero transport/network imports.
- [ ] Unit, negative, boundary, concurrency, crash/corruption replay, law/oracle tests, module docs, and DRIFT contracts agree.
