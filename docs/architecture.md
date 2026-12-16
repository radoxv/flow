# Architecture and Acyclic Import DAG — `radoxv/flow`

`radoxv/flow` sits in **Phase 03 (Core / Infrastructure)** of the V6 industrial
ecosystem DAG. It provides three composable, explicit-lifetime stream and
telemetry surfaces (`flow`, `flow.window`, `flow.telemetry`) built over the
published upstream V6 stack — `radoxv/base`, `radoxv/memory`, `radoxv/kernels`,
`radoxv/collections`, `radoxv/tasks`, and `radoxv/storage` — plus audited V
0.5.3 `vlib`, with zero network transport code and a strictly acyclic import
DAG.

## 1. Repository Layout & Surface Mapping

Root-level V module layout (`v.mod` with `name: 'flow'` at repository root
alongside `flow.v` and two submodule directories `window/` and `telemetry/`)
guarantees identical import paths (`import flow`, `import flow.window`,
`import flow.telemetry`) both inside the repository and from external
`VMODULES` consumers (verified by `make ext-probe`), with zero `vlib` name
shadowing (`build-submodule-vlib-conflict` in `vlint.toml`).

```text
flow.v                          # Layer 0: root module `flow` (version, error codes, Batch[T])
channel.v                       # Layer 0: bounded concurrent Channel[T] + BackpressurePolicy
pipeline.v                      # Layer 0: zero-boxing SourceRef, StageRef, BatchSinkRef, fused/channel pipelines
checkpoint.v                    # Layer 0: CheckpointStore backed by storage.journal (at_most_once / at_least_once)
window/                         # Layer 0: `flow.window` (WindowSpan, WatermarkTracker, WindowEngine, StatsAggregate, IntAggregate, Swag[T], DabaLite[T], Fiba[T])
telemetry/                      # Layer 1: `flow.telemetry` (V6 `telemetry`: Sample, SampleBatch, SensorRef, TelemetrySpool v1/v2, Gorilla v2 codec, TelemetryWindow)
docs/
  architecture.md               # This document
  api-design.md                 # Design Standard 0.2 rules and API review checklist
  ownership-lifetime.md         # GC default & -gc none ownership, concurrency, delivery & durability, error atomicity
  laws.md                       # Mathematical laws and independent oracles per module
  contract.md                   # DRIFT 0.3 assurance boundary and 41-case scenario registry
  testing.md                    # Verification gates (unit, laws, crash/corruption, LSan, TSan, vlint, DRIFT)
  governance.md                 # Owner-controlled DRIFT governance activation
  evidence.md                   # Evidence capture and reproducibility
  release.md                    # Release and packaging checklist
  modules/                      # Per-module public API & invariant specs (3 files)
.drift/
  config.toml                   # Area configuration (owner approval required)
  profiles/flow-api@1.toml      # Typed domain profile
  contracts/flow-*.toml         # 3 behavioural contracts (41 cases total)
vlint.toml                      # Fail-closed schema v2 policy (gc_none = true, v_version = "0.5.3")
examples/basic/                 # Compilable runnable tour across all 3 modules
tools/                          # Dev-only scripts, tools/v-commit, and tools/drift/ (bridge, tests, runners)
```

## 2. Strictly Acyclic DAG (External & Internal)

Production runtime imports flow strictly downward and are audited by an
explicit per-module allow-list, `v.mod` direct-dependency allow-list,
bare-submodule rejection (`window`, `telemetry`), and forbidden-prefix list
(`codec`, `query`, `check`, `bench`, `observe`, `wire`, `security`, `iot`,
`ai`, `drift_v`, `net`, `syncdata`, `search`, `state`, `cpu`, `data`,
`geometry`) in `python3 tools/check_imports.py`:

```text
radoxv/flow (Phase 03 — Core / Infra, Layer 3c):
  Layer 1:  flow.telemetry   ──► flow, flow.window,
                                 base.{errors,context,clock,resources}, memory,
                                 kernels, kernels.{units,stats},
                                 storage.{journal,pages}, tasks.byteio,
                                 vlib:{math,time}
  Layer 0:  flow             ──► base.{errors,context,resources,clock}, memory,
                                 collections.{queue,hash}, tasks.byteio,
                                 storage.{journal,pages},
                                 vlib:{sync,sync.stdatomic,time}
            flow.window      ──► base.{errors,clock}, memory,
                                 kernels, kernels.{numeric,stats},
                                 vlib:{math,math.bits,time}

Direct external runtime dependencies declared in v.mod (zero cycles; exact tested refs live in .github/workflows/ci.yml):
  radoxv/storage     ──► base, memory, kernels, collections, codec (transitive), tasks
  radoxv/tasks       ──► base, memory, collections
  radoxv/collections ──► base, memory
  radoxv/kernels     ──► base, memory
  radoxv/memory      ──► base
  radoxv/base        ──► vlib only
```

> **Note on `collections.hash` in `flow`:** V 0.5.3's default `-skip-unused`
> pass omits emitting the C typedef for `storage.pages.BufferPool.page_table`
> (`collections.hash.HashMap[u64, int]`) when a consumer imports
> `storage.journal` without instantiating a method on `HashMap[u64, int]`.
> `flow` includes a zero-allocation `fn init()` calling `len()` on a
> zero-valued `hash.HashMap[u64, int]{}` so every consumer of `flow` and
> `flow.telemetry` compiles cleanly on V 0.5.3 without special compiler flags.

> **Note on `codec`:** `flow` production source files **never** import `codec`
> (`tools/check_imports.py` forbids `codec` in `flow`). Because `radoxv/storage`
> transitively imports `radoxv/codec`, `.github/workflows/ci.yml` includes the
> pinned `radoxv/codec` entry in `v_deps` so CI can compile `storage.journal`,
> while `v.mod` lists only `flow`'s 6 direct runtime dependencies.

### Runtime vs Dev Import Separation

| Relation kind | Modules / artifacts | Enters runtime DAG? |
|---|---|---|
| `runtime_import` | Edges shown above (`flow`, `flow.window`, `flow.telemetry`, `base.*`, `memory`, `kernels*`, `collections.queue`, `tasks.byteio`, `storage.{journal,pages}`, audited `vlib`) | Yes |
| `test_import` | `*_test.v` and `*_laws_test.v` files across root and both submodules (`os` allowed in file-persistence tests only) | No (test build only) |
| `tool` | `tools/*.py`, `vlint`, `drift`, `tools/drift/bridges/drift_v` | No |
| `concept` | Downstream transport/domain adapters (`iot -> flow.telemetry`, `wire -> flow`, `observe -> flow.telemetry`) | No |

## 3. Disjoint Local Error Code Ranges

To keep numeric error discrimination unambiguous across the V6 stack
(`base` `1000..8999`, `memory` `10000..10999`, `collections`/`kernels`
`20000..21199`, `codec`/`tasks` `30000..30999`, `storage` `40000..40599`),
`radoxv/flow` allocates `50000..50299` (100 codes per module), always paired
with canonical `base.errors.Code` categories via `errors.new_literal(...)`:

| Module | Range | Spec |
| --- | --- | --- |
| `flow` | `50000..50099` | [docs/modules/flow.md](modules/flow.md) |
| `flow.window` | `50100..50199` | [docs/modules/window.md](modules/window.md) |
| `flow.telemetry` | `50200..50299` | [docs/modules/telemetry.md](modules/telemetry.md) |

## 4. Key Architectural Decisions

### A. Strict Separation of Stream Processing from Network Transport
`flow` deliberately imports zero networking or protocol libraries (`net`,
`wire`, `iot`, OPC UA, MQTT). Pull sources, fused stages, batch sinks, and
device sensors connect via zero-boxing callback structs (`SourceRef[T]`,
`StageRef[T]`, `BatchSinkRef[T]`, `ItemSinkRef[T]`, `SensorRef`). This keeps
stream semantics, backpressure, windowing, checkpointing, and offline spooling
100% deterministic, offline-testable, and portable across Linux and Windows.

### B. Atomic Backpressure over `collections.queue.Ring[T]` & Zero-Leak Eviction
`Channel[T]` protects an explicit-capacity `collections.queue.Ring[T]` with a
ref-counted mutex and cooperative `base.context.Context` semaphore waiters.
All four `BackpressurePolicy` modes (`.block`, `.drop_newest`, `.drop_oldest`,
`.fail_fast`) execute atomically under one lock without TOCTOU races. Under
`.drop_oldest`, `send` returns the evicted oldest element inside `SendResult[T]`
so callers retain ownership and can inspect or `destroy()` heap-backed elements
with zero leaks under `-gc none`.

### C. Zero Hidden Threads & Operator Fusion
`run_batch_pipeline` executes source pull, ordered `StageRef[T]` operator
fusion, bounded `Batch[T]` buffering, and `BatchSinkRef[T]` flushing inside the
caller's thread with zero hidden background threads. Callers who want concurrent
stages explicitly compose `Channel[T].clone_handle()` with `pump_to_channel`
and `drain_channel_to_sink` on threads or `tasks` scopes they control.

### D. Honest Delivery Semantics via `storage.journal`
`CheckpointStore` persists `FCKP` binary frames into an owned
`storage.journal.Journal` with unconditional Castagnoli CRC32C verification.
Callers must explicitly choose `DeliveryMode.at_most_once` or
`DeliveryMode.at_least_once`. End-to-end "exactly-once" is intentionally absent
because it requires external transactional sink coordination outside `flow`.

### E. Explicit Clock Domains, Associative Monoids & Dimensional Telemetry
`flow.window` separates `.event_time` from `.processing_time` (driven by
`base.clock.ManualClock` or `base.clock.SystemClock`) and delegates statistical
reductions to `kernels.stats.Moments` (`StatsAggregate`) alongside checked
`IntAggregate`. `flow.telemetry` binds every `Sample` to a validated
`base.clock.Timestamp`, `kernels.units.Quantity`, and `SampleQuality` in a
zero-heap value struct, normalizes into columnar `SampleBatch` buffers, spools
offline onto `storage.journal` under explicit `LossPolicy`, and aggregates
through `flow.window`.
