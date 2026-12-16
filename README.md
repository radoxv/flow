# flow

[![CI](https://img.shields.io/github/actions/workflow/status/radoxv/flow/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/radoxv/flow/actions/workflows/ci.yml)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5D87BF?style=flat-square)
[![License: MIT](https://img.shields.io/badge/license-MIT-455A64?style=flat-square)](LICENSE)
[![Sponsor](https://img.shields.io/badge/sponsor-rad--ox-EA4AAA?style=flat-square&logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Stream processing, event-time windows, and telemetry spooling for V: bounded
backpressure channels, batch pipelines, journaled checkpoints, tumbling/sliding/session
windows with watermarks, and unit-checked sensor telemetry.

- **Transport-free:** no networking stack inside `flow`; protocol drivers (MQTT, OPC UA, HTTP, gRPC) plug in through `SourceRef`, `BatchSinkRef`, and `SensorRef`.
- **Safe eviction under `-gc none`:** `close()`/`destroy()` clean up idempotently, and `.drop_oldest` returns the evicted value in `SendResult[T]` so callers can free it.
- **Explicit policies:** backpressure, delivery mode, clock domain, late-data handling, and durability tiers are always passed in; `.unset` values fail closed.

## Installation

Add `flow` and its direct dependencies to your `v.mod` (exact tested refs including transitive `codec` live in [`.github/workflows/ci.yml`](.github/workflows/ci.yml)):

```v
Module {
	name: 'my_app'
	version: '0.1.0'
	dependencies: [
		'https://github.com/radoxv/flow',
		'https://github.com/radoxv/base',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/kernels',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/tasks',
		'https://github.com/radoxv/storage',
	]
}
```

For verified multi-module installation from pinned release tarballs, see the
[organization distribution guide](https://github.com/radoxv/.github/blob/main/README.md#ecosystem-bill-of-materials-bom-and-clean-room-smoke-test)
([`ecosystem/versions.json`](https://github.com/radoxv/.github/blob/main/ecosystem/versions.json)
and [`tools/bootstrap_vmodules.py`](https://github.com/radoxv/.github/blob/main/tools/bootstrap_vmodules.py)).

## Quick Start

Send temperature samples through a bounded channel and aggregate them in a
10-second tumbling event-time window:

```v
module main

import base.clock
import base.context as bctx
import base.errors
import flow
import flow.telemetry
import flow.window
import kernels.units
import time

fn run() ! {
	mut ctx := bctx.background()
	mut ch := flow.new_channel[telemetry.Sample](flow.ChannelConfig{
		capacity:     8
		backpressure: .fail_fast
	})!
	defer {
		ch.destroy()
	}

	ts0 := clock.new_timestamp(100, 0, 0, .utc_z, 0, .manual)!
	ts1 := clock.new_timestamp(105, 0, 0, .utc_z, 0, .manual)!
	wm := clock.new_timestamp(110, 0, 0, .utc_z, 0, .manual)!

	_ = ch.send(mut ctx, telemetry.new_sample(1, 0, 1, ts0, units.new_quantity(20.0,
		units.unit_celsius())!, .good)!)!
	_ = ch.send(mut ctx, telemetry.new_sample(1, 0, 2, ts1, units.new_quantity(298.15,
		units.unit_kelvin())!, .good)!)!
	ch.close()

	mut tw := telemetry.new_telemetry_window(telemetry.TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			size:               10 * time.second
			allowed_lateness:   0
			max_active_windows: 8
			max_side_output:    0
		}
	})!
	defer {
		tw.destroy()
	}

	for {
		sample, ok := ch.recv(mut ctx)!
		if !ok {
			break
		}
		_ = tw.accept_sample(sample)!
	}

	mut emitted := tw.advance_watermark(wm)!
	defer {
		emitted.destroy()
	}
	res := emitted.at(0)!
	assert res.stats.count() == 2 && res.stats.mean()! > 22.4 && res.stats.mean()! < 22.6
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('flow quick start failed')
		exit(1)
	}
}
```

See [`examples/basic/main.v`](examples/basic/main.v) for checkpointing and
offline telemetry spooling (verified leak-free under `-gc none` with `make lsan`).

## Modules

| Module | Import | Summary |
| :--- | :--- | :--- |
| [Flow](docs/modules/flow.md) | `import flow` | Bounded `Channel[T]`, `Batch[T]`, pull/push pipelines (`SourceRef`, `StageRef`, `BatchSinkRef`), `storage.journal` `CheckpointStore` |
| [Window](docs/modules/window.md) | `import flow.window` | Tumbling/sliding/session `WindowEngine` (hash-indexed with free-slot bitmap), min-tree `WatermarkTracker`, `ClockDomain`, `LatePolicy`, `StatsAggregate`/`IntAggregate`, Two-Stack `Swag[T]`, worst-case `O(1)` `DabaLite[T]`, out-of-order Finger B-Tree `Fiba[T]` |
| [Telemetry](docs/modules/telemetry.md) | `import flow.telemetry` | Unit-checked `Sample`, columnar `SampleBatch`, `SensorRef`, offline `TelemetrySpool` (`TSMP` v1 + Gorilla `TSMB` v2), bit-exact Gorilla v2 time-series block codec (`TSGB`), `TelemetryWindow` |

## Scope & Limits

- **No end-to-end "exactly-once" promise:** `CheckpointStore` offers `.at_most_once` (checkpoint saved and synced before sink write; a crash may drop an in-flight batch) or `.at_least_once` (saved after sink ack; crash replays require an idempotent sink).
- **Durability inherits `storage.journal`:** `.buffered_write` is not power-loss durable until `sync()` finishes, and OS flush barriers cannot override non-compliant hardware caches.
- **Not hard real-time:** `flow.telemetry` separates event/manual clocks from wall-clock jitter and makes no WCET or functional-safety claims.

## Documentation

- [Architecture & Import DAG](docs/architecture.md) · [API Design](docs/api-design.md)
- [Ownership, Lifetime & Concurrency](docs/ownership-lifetime.md) · [Mathematical Laws](docs/laws.md)
- [Behaviour Contracts (DRIFT)](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md) · [Release Checklist](docs/release.md)

## Verification & Development

Pins live in [`.v-version`](.v-version), [`tools/v-commit`](tools/v-commit),
[`vlint.toml`](vlint.toml), [`tools/drift/cli-version`](tools/drift/cli-version),
and [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (3 contracts / 41
cases). Install dependencies in `~/.vmodules` or as sibling
checkouts.

```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check   # full local verification gate (includes lsan + tsan)
make package                                  # reproducible source archive and SHA256SUMS in .build/dist
```

<details>
<summary>Individual verification targets</summary>

`make check-imports`, `make check-docs`, `make ext-probe`, `make fmt`, `make vet`, `make test`, `make lsan`, `make tsan`, `make lint`, `make drift-check`, `make drift-gate`, and `make bridge-provenance`.

</details>

Shared CI in [`radoxv/.github`](https://github.com/radoxv/.github) runs docs
checks, native Linux/Windows tests, Linux ASan/LSan/UBSan and TSan checks,
`vlint`, and DRIFT schema validation. The mutation-backed DRIFT gate runs
locally and on protected releases.

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT — see [`LICENSE`](LICENSE).
