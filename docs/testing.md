# Verification Strategy — `radoxv/flow`

Verification separates native tests, deterministic `ManualClock` and
crash/corruption simulation, Linux `-gc none` ASan/LSan/UBSan checks,
ThreadSanitizer concurrency checks, static policy linting (`vlint`),
documentation and import audits, external consumer probes, Windows cross-check,
and owner-controlled DRIFT gates.

## Verification Gates

| Command | Scope | Pass criterion |
|---|---|---|
| `make check-imports` (`python3 tools/check_imports.py`) | All production `.v` files across root, `window/`, `telemetry/`, `examples/`, plus `v.mod` direct deps | 0 import cycles, 0 bare submodule imports, 0 forbidden prefixes (`codec`, `query`, `check`, `bench`, `observe`, `wire`, `security`, `iot`, `ai`, `drift_v`, `net`), strictly allow-listed Phase-03 deps |
| `make check-docs` | Version parity, Markdown links, DRIFT contract/case counts, module doc coverage, and README Quick Start | Documentation checks pass and Quick Start compiles with `-W -gc none -check` |
| `make ext-probe` | External `VMODULES` consumer importing `flow`, `flow.window`, and `flow.telemetry` | Compiles and **executes** cleanly under both default GC and `-gc none` + ASan/LSan/UBSan (`0` leaks) |
| `make fmt` | Root `*.v`, `window/`, `telemetry/`, `examples/` | 0 formatting diffs (`v fmt -verify`) |
| `make vet` | Per-file `v vet` across **all** `.v` files including `*_test.v` | 0 diagnostics (empty stdout/stderr) |
| `make test` (`python3 tools/test.py`) | Every `*_test.v` + `examples/**/main.v` (GC default) | All unit, negative, boundary, concurrency, law, and example tests pass |
| `make lsan` | Every `*_test.v` and `examples/*/main.v` compiled under `-gc none` with GCC ASan/LSan/UBSan | **0 leaks** (`LSAN_OPTIONS=exitcode=23`), 0 ASan/UBSan/UAF/OOB findings |
| `make tsan` | `flow_test.v` and `flow_laws_test.v` under `-gc none` with GCC ThreadSanitizer and `setarch -R` | 0 data races reported |
| `make lint` | Complete schema v2 policy in `vlint.toml` (`version = 2`, `gc_none = true`, `v_version = "0.5.3"`) | 0 errors and **0 warnings** |
| `make drift-check` | `.drift/` config, profile, and 3 module contracts | `drift check .drift` passes with 0 findings |
| `make drift-gate` | Local development DRIFT gate (`bridge-provenance` + `tools/drift/tests/` + contract mutants) | All 3 contracts `verified` and mutants `killed` (owner approval required before green status) |
| `make bridge-provenance` | `tools/drift/bridges/drift_v/PROVENANCE.sha256` | All vendored bridge SHA-256 digests match |

## Test Categories Required per Module

Every module ships both focused unit/boundary/negative/fault tests
(`<module>_test.v`) and mathematical law / stateful model tests
(`<module>_laws_test.v`):

1. **Boundary & negative inputs:** zero values (`Struct{}`), `.unset` policy
   enums, capacity <= 0, invalid window geometries (`slide > size`, negative
   offset/gap), NaN/Inf samples, dimension mismatches, canceled/expired
   contexts, and `i64`/`u64` overflow boundaries.
2. **Backpressure, late data & loss policies:** all 4 `BackpressurePolicy`
   modes (`.block`, `.drop_newest`, `.drop_oldest`, `.fail_fast`), all 3
   `LatePolicy` modes (`.drop`, `.side_output`, `.fail`), `allowed_lateness`
   late firings and purge, and all 3 spool `LossPolicy` modes (`.fail_fast`,
   `.drop_newest`, `.drop_oldest`).
3. **Crash-replay, compaction & corruption:** close-and-reopen persistence
   tests for `CheckpointStore` and `TelemetrySpool`, `.at_most_once` vs
   `.at_least_once` crash ordering, torn tail recovery vs mid-log CRC bit-flip
   fail-closed rejection, and `tasks.byteio` export.
4. **Independent oracles & state-aware model testing:** fixed-seed stateful
   sequences verified against plain independent reference models, printing the
   seed on failure.
5. **Concurrency (`make tsan`):** multi-threaded MPMC `Channel[T]` producers
   and consumers across `.block` (with cancellation/timeout), `.drop_newest`,
   `.drop_oldest`, and `.fail_fast`, plus concurrent `pump_to_channel` /
   `drain_channel_to_sink`.
6. **Memory safety (`make lsan`):** 0 leaked heap bytes across normal, error,
   eviction, and corruption paths under `-gc none`.

## Claim Boundaries

- Fixed-seed model tests and fault injection are fast falsification, not formal
  machine-checked proofs.
- Checkpoint and spool durability tests verify `storage.journal` framing and
  OS sync boundaries; they cannot certify physical storage hardware compliance.
- Telemetry window tests verify deterministic event/manual clock semantics;
  they make no hard real-time or WCET claims.
- Ordinary CI is not the protected DRIFT release gate; see `docs/governance.md`
  and `docs/evidence.md`.
