# AGENTS.md — radoxv/flow

Explicit-lifetime V 0.5.3 streaming, windowing, and telemetry library (pin:
`tools/v-commit`). Support default GC and `-gc none`. `flow.v` is the root
module; `window` and `telemetry` are submodules.

## Read only what the change needs

1. Start with `README.md`, the target module, and its nearby tests. When DRIFT
   is active, query `drift recall query` to locate the relevant seam. Do not
   bulk-read `docs/` or all contracts.
2. Public API → `docs/api-design.md` and `docs/modules/<module>.md`.
3. Manual memory (`-gc none`), concurrency, or delivery semantics → `docs/ownership-lifetime.md`.
4. Covered behaviour → only the affected `.drift/contracts/flow-<module>.toml`
   (`flow-core.toml` for root) and `docs/contract.md`.
5. V compiler or `vlib` bugs → follow the [upstream V guide](https://github.com/radoxv/.github/blob/main/docs/upstream-v.md).

## Hard invariants

- Keep imports acyclic and transport-free: `radoxv/base`, `radoxv/memory`,
  `radoxv/kernels`, `radoxv/collections`, `radoxv/tasks`, and `radoxv/storage`
  are the **only** direct external runtime dependencies; `codec`, `query`,
  `check`, `bench`, `observe`, `wire`, `security`, `iot`, `ai`, `drift_v`, and
  `net` are forbidden in production. Always use qualified submodule imports
  (`flow.window`, `flow.telemetry`). Run `make check-imports`.
- Fail closed on `.unset` policies, zero values, out-of-bounds capacities or
  window geometries, watermark regressions (in strict mode), late data under
  `.fail`, non-monotonic checkpoints, physical dimension mismatches, and
  corrupt journal records; never partially mutate observable state on rejection.
- Keep delivery, durability, and timing claims honest: `flow` provides explicit
  `.at_most_once` and `.at_least_once` checkpointing (never end-to-end
  "exactly-once" without external coordination), inherits `storage.journal`
  durability limits (`append != fsync` under `.buffered_write`), and makes no
  hard real-time claims.
- Keep unsafe code confined and avoid interface boxing (`mem-interface-box-leak`).
  Under `-gc none`, make `close()`/`destroy()` strictly idempotent on all owning
  types, return evicted `.drop_oldest` items via `SendResult[T]`, release caught
  `IError` with `errors.destroy_error(err)`, isolate narrow-scalar Result
  unwraps from functions owning stack structs, and avoid fixed-size array fields
  in generic structs. Set `V_C_ERROR_BUG_REPORT_DISABLED=1` for V checks.
- Never weaken checks or oracles. Preserve negative, corruption, replay,
  concurrency, and failing-seed tests; report missing or blocked evidence.
  Never fabricate observations, edit trust roots/workflows without explicit
  owner approval, or run `drift approve` on the owner's behalf.
- Update `CHANGELOG.md` under `## [Unreleased]` or use the `skip-changelog`
  label. On green code PRs, consider a
  [Countergreen](https://github.com/rad-ox/countergreen) test-adequacy review
  before merge and an [Assertide](https://github.com/rad-ox/assertide)
  evidence-bound check on completion/release handoffs.

## Verify

- Targeted: `make check-imports`, `make check-docs`, `make ext-probe`,
  `make fmt`, `make vet`, `make test`, `make lsan`, `make tsan`, `make lint`.
- Full: `make check` runs all checks plus `drift-check`, `drift-gate`, and
  `bridge-provenance`. Report exactly what passed, failed, or was not run.
