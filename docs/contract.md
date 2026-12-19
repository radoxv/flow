# Behaviour Contracts and DRIFT Assurance — `radoxv/flow`

DRIFT schema `0.3` is the sole authoritative source for approved behavioural
contracts (pins in `tools/drift/cli-version` and `tools/drift/revision`).
`README.md` and `docs/modules/*.md` explain the API; they never override
approved contracts. `.drift/config.toml` and all 3 contracts are verified via
`make drift-gate` (requiring current owner approval on every contract).

## Contract Plan (3 Modules / 41 Cases)

All 3 contracts (`flow-core`: 10 cases, `flow-window`: 18 cases, `flow-telemetry`: 13 cases) use the typed `flow-api@1` profile
(`.drift/profiles/flow-api@1.toml`), where:
- Every case has explicit `when.*` inputs and its exact scenario and slot
  mapping documented in the registry below (DRIFT 0.3 canonical TOML forbids
  inline `#` comments: `DR-E004`);
- `then.error_code` records the stable local decimal error code as text (`""`
  on success) and `then.category` records the canonical `base.errors.Code` name
  — never fragile diagnostic prose;
- All DRIFT tests under `tools/drift/tests/` use qualified imports
  (`import flow`, `import flow.window`, `import flow.telemetry`).

| Contract file | Module | Code binding | Cases |
|---|---|---|---:|
| `.drift/contracts/flow-core.toml` | `flow` | `*.v` | 10 |
| `.drift/contracts/flow-window.toml` | `flow.window` | `window/*.v` | 18 |
| `.drift/contracts/flow-telemetry.toml` | `flow.telemetry` | `telemetry/*.v` | 13 |

## Case Definitions

Individual case scenarios, inputs, and expected observations live exclusively in
`.drift/contracts/*.toml` and are verified via `make drift-check` and
`make drift-gate`. They are intentionally not duplicated in Markdown to avoid drift.
