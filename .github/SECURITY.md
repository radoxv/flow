# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Do not disclose vulnerabilities in public issues, discussions, or pull requests.
Use one of these private channels:

1. [GitHub Private Vulnerability Reporting](https://github.com/radoxv/flow/security/advisories/new).
2. Email `rad-ox@users.noreply.github.com` with `[SECURITY] flow` in the subject.

Include the affected version, OS and architecture, V version (`v version`),
a minimal reproduction, and the impact and conditions needed to trigger it.
Sanitize journal files, checkpoints, and telemetry dumps before sharing.

## Security Model and Verification

- **Minimal acyclic dependencies.** All 3 modules (`flow`, `flow.window`,
  `flow.telemetry`) depend directly ONLY on `radoxv/base`, `radoxv/memory`,
  `radoxv/kernels`, `radoxv/collections`, `radoxv/tasks`, `radoxv/storage`, and
  audited V 0.5.3 `vlib`, enforced by `python3 tools/check_imports.py`. Network
  transport protocols are excluded from this repository.
- **Fail-closed defaults and policy separation.** Zero values (`Struct{}`,
  `.unset`), invalid capacities/window geometries, mismatched physical
  dimensions, late data under `.fail`, non-monotonic checkpoints, and corrupt
  journal frames fail closed rather than falling back to hidden defaults.
- **Integrity vs cryptographic authentication.** Persisted checkpoints and
  offline telemetry spools inherit Castagnoli CRC32C framing from
  `storage.journal`; CRC32C detects accidental corruption and torn writes, not
  an active attacker who can modify files and recompute checksums.
- **Manual-memory and concurrency safety.** `make lsan` compiles and runs every
  module test suite and example under `-gc none` with ASan, LSan, and UBSan
  (`0` leaks), `make tsan` checks concurrent channel/pipeline suites under GCC
  ThreadSanitizer (`0` data races), and `vlint` enforces the schema v2 policy
  in [`vlint.toml`](../vlint.toml).
- **Offline verification.** The Makefile exports
  `V_C_ERROR_BUG_REPORT_DISABLED=1` so V compiler checks do not send compile
  snippets externally. `make bridge-provenance` checks the vendored MIT DRIFT V
  bridge against `tools/drift/bridges/drift_v/PROVENANCE.sha256`.

See the [release checklist](../docs/release.md) and
[governance guide](../docs/governance.md) for repository controls.
