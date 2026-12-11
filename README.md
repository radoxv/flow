# flow

[![CI](https://github.com/radoxv/flow/actions/workflows/ci.yml/badge.svg)](https://github.com/radoxv/flow/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5d87bf.svg)
[![GitHub Sponsors](https://img.shields.io/badge/Sponsor-rad--ox-ea4aaa?logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Explicit-lifetime stream processing, event-time windowing, and industrial
telemetry primitives for **V**: bounded concurrent backpressure channels,
bounded batches, zero-boxing pull/push operator pipelines, `storage.journal`
checkpointing, tumbling/sliding/session windows with monotonic watermarks and
late-data policies, and dimension-checked telemetry series with offline
spooling.

- **Processing strictly separated from transport:** `flow`, `flow.window`, and
  `flow.telemetry` implement pure dataflow, windowing, checkpointing, and
  offline spooling with zero network stack dependencies. Protocol drivers
  (OPC UA, MQTT, Modbus, gRPC, HTTP) plug in through zero-boxing callback
  handles (`SourceRef`, `BatchSinkRef`, `SensorRef`) from external transport
  packages.
- **Explicit lifecycle (`-gc none` & default GC):** owning containers
  (`Channel[T]`, `Batch[T]`, `CheckpointStore`, `Checkpoint`,
  `WatermarkTracker`, `WindowEngine`, `WindowBatch`, `LateEventBatch`,
  `SampleBatch`, `TelemetrySpool`, `SpoolCursor`, `TelemetryWindow`,
  `TelemetryWindowBatch`) release heap and OS descriptors idempotently via
  `close()` / `destroy()`. Evicted items under `.drop_oldest` are returned in
  `SendResult[T]` so callers never leak owned values.
- **Mechanism separated from policy:** `BackpressurePolicy` (`.block`,
  `.drop_newest`, `.drop_oldest`, `.fail_fast`), `DeliveryMode`
  (`.at_most_once`, `.at_least_once`), `ClockDomain` (`.event_time`,
  `.processing_time`), `LatePolicy` (`.drop`, `.side_output`, `.fail`),
  `QualityPolicy`, `LossPolicy`, capacities, and durability modes are always
  supplied explicitly. Zero values and `.unset` enums fail closed.
- **Honest delivery, durability & timing claims:** checkpoints and offline
  spools persist through `storage.journal` (CRC32C framed). `flow` supports
  explicit `.at_most_once` and `.at_least_once` checkpoint ordering and **never
  promises end-to-end "exactly-once" delivery** without external transactional
  sink coordination or idempotent sink deduplication. Telemetry acquisition
  makes **no hard real-time or functional-safety guarantees**.
- **Minimal acyclic DAG:** direct runtime dependencies are exclusively
  [`radoxv/base`](https://github.com/radoxv/base),
  [`radoxv/memory`](https://github.com/radoxv/memory),
  [`radoxv/kernels`](https://github.com/radoxv/kernels),
  [`radoxv/collections`](https://github.com/radoxv/collections),
  [`radoxv/tasks`](https://github.com/radoxv/tasks), and
  [`radoxv/storage`](https://github.com/radoxv/storage) — with exact pinned
  tags (including `storage`'s transitive dependency) in
  [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

## Installation

Add `flow` and its runtime dependencies to your `v.mod`:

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

## Quick Start

Push typed telemetry samples through a bounded backpressure channel, aggregate
in a 10-second tumbling event-time window with explicit watermark advancement,
and persist an at-least-once checkpoint under `-gc none`.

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

	s0 := telemetry.new_sample(1, 0, 1, ts0, units.new_quantity(20.0, units.unit_celsius())!,
		.good)!
	s1 := telemetry.new_sample(1, 0, 2, ts1, units.new_quantity(298.15, units.unit_kelvin())!,
		.good)!
	_ = ch.send(mut ctx, s0)!
	_ = ch.send(mut ctx, s1)!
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

	ingest_channel(mut ctx, mut ch, mut tw)!

	mut emitted := tw.advance_watermark(wm)!
	defer {
		emitted.destroy()
	}
	assert emitted.len() == 1
	res := emitted.at(0)!
	assert res.stats.count() == 2
	avg := res.stats.mean()!
	assert avg > 22.4 && avg < 22.6

	mut store := flow.open_checkpoint_store_memory(flow.CheckpointStoreConfig{
		pipeline_id:     'temp-pipe'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 256
		max_total_bytes: 8192
	})!
	defer {
		store.destroy()
	}
	state := [u8(`o`), `k`]
	defer {
		unsafe { state.free() }
	}
	meta := store.save(&ctx, 1, 2, 110_000_000_000, true, state)!
	assert meta.epoch == 1 && meta.source_offset == 2
}

fn ingest_channel(mut ctx bctx.Context, mut ch flow.Channel[telemetry.Sample], mut tw telemetry.TelemetryWindow) ! {
	for {
		sample, ok := ch.recv(mut ctx)!
		if !ok {
			break
		}
		_ = tw.accept_sample(sample)!
	}
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('flow quick start failed')
		exit(1)
	}
}
```

See the [example entrypoint](examples/basic/main.v) covering all 3 modules
(`flow`, `flow.window`, and `flow.telemetry`).

## Modules

| Module | Import | V6 Surface | Use it for |
| --- | --- | --- | --- |
| [Flow](docs/modules/flow.md) | `import flow` | `flow` | Bounded `Channel[T]` with explicit `BackpressurePolicy`, `Batch[T]`, zero-boxing pull/push pipelines (`SourceRef`, `StageRef`, `BatchSinkRef`), and `storage.journal`-backed `CheckpointStore` |
| [Window](docs/modules/window.md) | `import flow.window` | `flow.window` | Tumbling, sliding, and session `WindowEngine`, monotonic multi-source `WatermarkTracker`, explicit `ClockDomain` and `LatePolicy`, and associative `StatsAggregate`/`IntAggregate` monoids |
| [Telemetry](docs/modules/telemetry.md) | `import flow.telemetry` | `telemetry` | Dimension-checked `Sample` (`base.clock.Timestamp` + `kernels.units.Quantity` + `SampleQuality`), columnar `SampleBatch`, zero-boxing `SensorRef`, offline `TelemetrySpool` (`storage.journal` + `LossPolicy`), and `TelemetryWindow` |

## Honest Delivery, Durability & Timing Semantics

- **No end-to-end "exactly-once" promise:** `CheckpointStore` enforces explicit
  `DeliveryMode.at_most_once` (in `run_checkpointed_batch`, checkpoint is saved
  and `sync()`ed to the configured durability barrier **before** sink write;
  crash may drop an in-flight batch, and power-loss protection requires
  `.fsync_data`/`.fsync_full`, not `.memory_only`) or
  `DeliveryMode.at_least_once` (checkpoint saved **after** the entire batch is
  acknowledged by the sink; crash replays uncommitted suffix and requires an
  idempotent sink for deduplication).
- **Honest persistence barriers:** `CheckpointStore.save` and
  `TelemetrySpool.append` inherit `storage.journal` durability tiers
  (`.memory_only`, `.buffered_write`, `.fsync_data`, `.fsync_full`). Under
  `.buffered_write`, `synced == false` until `sync()` completes; OS flush
  barriers cannot protect against non-compliant hardware write-back caches.
- **No hard real-time claims:** `flow.telemetry` separates deterministic
  event/manual clock domains from wall-clock jitter and makes no hard real-time,
  WCET, or functional-safety guarantees.

## Documentation

- [Architecture and import DAG](docs/architecture.md) · [API design](docs/api-design.md)
- [Ownership, lifetime, and concurrency](docs/ownership-lifetime.md) · [Mathematical laws](docs/laws.md)
- [DRIFT contracts](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md)
- [Release checklist](docs/release.md)

## Verification & Development

Pinned toolchain baselines live in machine-readable files: compiler baseline in
[`.v-version`](.v-version) (`V 0.5.3`) and [`tools/v-commit`](tools/v-commit),
static policy schema in [`vlint.toml`](vlint.toml), and DRIFT CLI/source pins
in [`tools/drift/cli-version`](tools/drift/cli-version) and
[`tools/drift/revision`](tools/drift/revision) (3 contracts / 30 cases).

Install the pinned runtime dependencies declared in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml) into `~/.vmodules/` or
check them out as sibling directories (`base`, `memory`, `kernels`,
`collections`, `codec`, `tasks`, `storage`).

```sh
make check   # imports, docs and Quick Start, external probe, fmt, vet, tests,
             # ASan/LSan/UBSan, TSan, lint, DRIFT with mutants, bridge provenance
make package # reproducible source archive and SHA256SUMS in .build/dist
```

[Organization CI](https://github.com/radoxv/.github) runs documentation checks,
native Linux and Windows tests, and Linux sanitizer, TSan, external-probe, and
`vlint` checks. The local DRIFT gate is separate from ordinary CI; see
[docs/governance.md](docs/governance.md) and [docs/evidence.md](docs/evidence.md).

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

Released under the [MIT License](LICENSE).
