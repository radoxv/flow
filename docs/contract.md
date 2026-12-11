# Behaviour Contracts and DRIFT Assurance — `radoxv/flow`

DRIFT schema `0.3` is the sole authoritative source for approved behavioural
contracts (pins in `tools/drift/cli-version` and `tools/drift/revision`).
`README.md` and `docs/modules/*.md` explain the API; they never override
approved contracts. `.drift/config.toml` and all 3 contracts are owner-approved
and verified via `make drift-gate`.

## Contract Plan (3 Modules / 30 Cases)

All 3 contracts (10 cases each) use the typed `flow-api@1` profile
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
| `.drift/contracts/flow-window.toml` | `flow.window` | `window/*.v` | 10 |
| `.drift/contracts/flow-telemetry.toml` | `flow.telemetry` | `telemetry/*.v` | 10 |

## Case Scenario & Slot Mapping Registry (30 Cases)

### `flow-core`

- **`channel-fifo-and-conservation`:** open `Channel[int]` with `cap = when.int_limit (4)`, `.fail_fast`; send `when.samples = [10, 20, 30]`, close, drain via `recv` -> `ok = true`, `items = [10, 20, 30]`, `int_output = stats.enqueued (3)`, `int_secondary = stats.dequeued (3)`, `int_tertiary = stats.offered (3)`, `bool_output = (recv after EOS returns false)`.
- **`channel-fail-fast-full-atomic`:** open `Channel[int]` with `cap = when.int_limit (2)`, `.fail_fast`; send `[1, 2]`, then send `3` -> fails `50004` (`.limit_exceeded`), `int_output = len (2)`, `int_secondary = stats.rejected_full (1)`, `int_tertiary = stats.offered (3)`, draining yields `items = [1, 2]`.
- **`channel-drop-newest-accounting`:** open `Channel[int]` with `cap = when.int_limit (2)`, `.drop_newest`; send `[1, 2, 3, 4]` -> 3 and 4 return `SendStatus.dropped_newest`, `int_output = stats.enqueued (2)`, `int_secondary = stats.dropped_newest (2)`, `int_tertiary = stats.offered (4)`, draining yields `items = [1, 2]`.
- **`channel-drop-oldest-eviction-handoff`:** open `Channel[int]` with `cap = when.int_limit (2)`, `.drop_oldest`; send `[1, 2, 3, 4]` -> exact FIFO evicted order returned in `SendResult.evicted` is `text_output = "1,2"`, `int_output = stats.offered (4)`, `int_secondary = stats.dropped_oldest (2)`, `bool_output = true` (every eviction had `has_evicted == true`), draining yields `items = [3, 4]`.
- **`channel-block-canceled-context-and-closed`:** open `Channel[int]` with `cap = 1`, `.block`, fill slot 0; park a sender thread on a live `base.context.Context` and cancel it from the coordinator -> wakes promptly with `50005` (`.canceled`, `bool_secondary = true`, `int_output = len (1)` unchanged); close channel and send fails `int_secondary = 50003` (`err_closed`, `bool_output = true`).
- **`channel-unset-policy-and-zero-value-rejected`:** `ChannelConfig` with `.unset` backpressure fails `50001` (`.invalid_input`), and zero-value `Channel[int]{}.try_send(1)` fails `int_output = 50002` (`err_uninitialized`).
- **`pipeline-fused-filter-map-and-batch-flush`:** run `run_batch_pipeline` over `[1, 2, 3, 4, 5]` with filter-even + double stages and `batch_cap = when.int_limit (2)` -> `ok = true`, `int_output = items_read (5)`, `int_secondary = items_filtered (3)`, `int_tertiary = items_written (2)`, `bool_output = reached_eof (true)`, sink received `items = [4, 8]`.
- **`checkpoint-save-restore-and-monotonic-conflict`:** open `CheckpointStore` (`pipeline_id = when.text_arg = "pipe-a"`, `.at_least_once`, `.buffered_write`); save epoch 1 offset 10 state `"s1"` (`bool_output = meta.synced == false`, raw field `false`), call `sync()`, save epoch 2 offset 25 state `"s2"`; attempting regressive epoch 2 or regressive offset 20 fails `50012` (`.conflict`, `bool_secondary = true` both rejected), while `latest()` still returns `int_output = epoch (2)`, `int_secondary = offset (25)`, `text_output = "s2"`.
- **`checkpoint-corrupt-and-pipeline-mismatch-fails-closed`:** save valid checkpoint for `"pipe-a"` under `.strict_fail`, export raw journal bytes; reopening with wrong `pipeline_id = "pipe-b"` fails `int_output = 50012` (`.conflict`); flipping byte offset `when.int_arg (50)` in exported journal and reopening under `.strict_fail` fails `50010` (`.corrupt`).
- **`checkpoint-compact-and-reopen-preserves-latest`:** save epochs 1, 2, 3 (`state = "s1", "s2", "s3"`), call `compact()`, assert physical journal bytes strictly shrank (`bool_output = (size_after < size_before)`), export raw bytes and reopen via `open_checkpoint_store_memory_from_bytes` -> `latest()` returns `int_output = epoch (3)`, `int_secondary = offset (30)`, `text_output = "s3"`, and saving epoch 4 offset 40 succeeds (`int_tertiary = 4`).

### `flow-window`

- **`tumbling-span-positive-and-negative-euclidean`:** evaluate `tumbling_span` for `size = 1000`, `offset = 0` on `ts = -1`, `0`, `999`, `1000` -> `ok = true`, `items = [-1000, 0, 0, 1000]` (exact start boundaries), `bool_output = true` (all half-open `end - start == 1000` and contain `ts`).
- **`sliding-spans-coverage-count-and-bounds`:** evaluate `sliding_spans_into` for `size = when.int_input (1000)`, `slide = when.int_arg (250)`, `offset = 0` at `ts = when.int_extra (500)` -> `ok = true`, `int_output = count (4)`, `items = [-250, 0, 250, 500]`; also verify non-divisor `size = 3, slide = 2, offset = 0, ts = 1` returns exact `1` span `[0, 3)` (`bool_output = true`).
- **`watermark-multi-source-min-and-monotonic`:** 2-source `WatermarkTracker` (`max_out_of_orderness = when.int_arg (100)`, `.clamp_monotonic`): observe source 0 at `1000` (`bool_output = current() is none`), observe source 1 at `800` -> `int_output = 700`; observe source 1 out-of-order at `600` -> clamped at `int_secondary = 700`; mark source 1 idle -> `int_tertiary = 900`; reactivate source 1 -> global `current()` holds `900` while `source_reading(1).watermark_ns` remains `700` (`bool_secondary = true`).
- **`watermark-strict-regression-rejected`:** 1-source `WatermarkTracker` with `.reject_regression`, `max_out_of_orderness = when.int_extra (100)`: observe `1000` (`wm = 900`), then observe `950` (raw event regression despite `950 > 900`) -> fails `50105` (`.conflict`) atomically keeping `int_output = current (900)`.
- **`tumbling-window-emit-and-purge-on-watermark`:** 10s tumbling event-time `WindowEngine` (`.drop`, `allowed_lateness = 0`): accept `(key=1, t=2s, 10.0)`, `(key=1, t=8s, 20.0)`, `(key=1, t=12s, 30.0)`; advance watermark to `10s` -> emits 1 window with exact span `text_output = "0:10000000000"`, `int_output = count (2)`, `int_secondary = int(mean) (15)`, leaving `int_tertiary = active_window_count (1)`.
- **`session-window-merges-bridging-out-of-order-events`:** session `WindowEngine` (`session_gap = 5s`, `.drop`): accept `(key=1, t=0s, 10.0)`, `(key=1, t=7s, 30.0)` (2 active sessions, `int_output = 2`), then accept bridging `(key=1, t=4s, 20.0)` (merges into 1 session, `int_secondary = 1`); advance watermark to `12s` -> emits 1 merged session with exact span `text_output = "0:12000000000"`, `int_tertiary = count (3)`, `bool_output = (mean == 20.0)`.
- **`late-policy-drop-and-side-output-and-fail`:** tumbling 10s engine with watermark at `10s`, `allowed_lateness = 0`: late event at `t=3s` under `.drop` returns `.late_dropped` (`int_output = late_dropped (1)`); under `.side_output` captures event in `drain_side_output()` (`int_secondary = 1`, `bool_output = true`); under `.fail` rejects atomically with `50106` (`.conflict`).
- **`allowed-lateness-late-firing-and-purge`:** tumbling 10s engine with `allowed_lateness = 5s`, `.drop`: accept `(t=2s, 10.0)`, advance watermark to `10s` -> initial emit (`bool_output = !is_late_firing`); accept late-but-allowed `(t=4s, 30.0)`, advance watermark to `12s` -> emits updated window (`is_late_firing == true`, `int_output = count (2)`, `int_secondary = int(mean) (20)`); advance watermark to `15s` -> emits `0` duplicate windows and purges (`int_tertiary = active_window_count (0)`, `bool_secondary = true`).
- **`processing-time-manual-clock-deterministic`:** `.processing_time` tumbling 10s engine driven by `base.clock.ManualClock`: calling event-time `accept` fails `int_output = 50104` (`err_clock_domain_mismatch`); `accept_at_clock` at `t=0s` and after `ManualClock.advance(5s)`, then watermark at `10s` emits exact span `text_output = "0:10000000000"` with `int_secondary = count (2)` (`ok = true`).
- **`window-unset-policy-and-zero-value-rejected`:** `WindowConfig` with `.unset` late policy fails `50101` (`.invalid_input`), invalid sliding `slide > size` fails `int_secondary = 50101`, and zero-value `WindowEngine{}.flush_all()` fails `int_output = 50102` (`err_uninitialized`).

### `flow-telemetry`

- **`sample-validate-and-unit-conversion`:** construct valid Celsius `Sample` (`25.0 C`), validate, convert to Kelvin -> `ok = true`, `int_output = round(K * 100) (29815)`; converting Celsius to meters fails `int_secondary = 50205` (`err_dimension_mismatch`), and zero-value `Sample{}.validate()` fails `int_tertiary = 50204` (`err_invalid_sample`).
- **`sample-batch-soa-unit-normalization-and-quality`:** `SampleBatch` (`cap = 4`, `canonical_unit = unit_celsius()`, `quality_policy = .good_only`): push `20.0 C (.good)`, `303.15 K (.good)` (normalized to `30.0 C`), and `99.0 C (.bad)` (filtered cleanly!) -> `ok = true`, `int_output = len (2)`, `int_secondary = filtered_quality (1)`, `items = [20, 30]` (nearest integer degrees C).
- **`sample-batch-dimension-mismatch-and-full-atomic`:** `SampleBatch` (`cap = 1`, `unit_meter()`, `.accept_all`): pushing `unit_second()` fails `int_output = 50205` (`err_dimension_mismatch`) leaving `len == 0`; push valid `5.0 m`, then 2nd push fails `50206` (`.limit_exceeded`, `err_full`) atomically keeping `int_secondary = len (1)`.
- **`sensor-ref-read-and-canceled-context`:** `SliceSensor` with 2 valid samples read via `SensorRef.read_into_batch` with `max_reads = when.int_limit (3)` reads `int_output = 2` and observes clean EOS (`bool_output = reached_eof (true)`); calling `SensorRef.read` with canceled context fails `50208` (`.canceled`).
- **`spool-fail-fast-full-atomic`:** `TelemetrySpool` (`max_samples = when.int_limit (2)`, `loss_policy = .fail_fast`, `.memory_only`, `max_total_bytes = min_spool_bytes(2)`): append 2 samples (`ok`), 3rd append fails `50206` (`.limit_exceeded`, `err_full`) atomically preserving `int_output = retained (2)` and `int_secondary = rejected_full (1)`.
- **`spool-drop-newest-loss-accounting`:** `TelemetrySpool` (`max_samples = when.int_limit (2)`, `loss_policy = .drop_newest`, `.memory_only`): append 4 samples (`Sample.seq = [101, 102, 103, 104]`) -> 3rd & 4th return `.dropped_newest`, `int_output = retained (2)`, `int_secondary = dropped_newest (2)`, replayed `Sample.seq`s are `items = [101, 102]`.
- **`spool-drop-oldest-bounded-ring-and-reopen`:** `TelemetrySpool` (`max_samples = when.int_limit (2)`, `loss_policy = .drop_oldest`, `.memory_only`, `max_total_bytes = min_spool_bytes(2)`): append 4 samples (`Sample.seq = [101, 102, 103, 104]`, performing two successive evictions); export raw bytes and reopen via `open_spool_memory_from_bytes` -> `int_output = dropped_oldest (2)`, `int_secondary = retained (2)`, `bool_output = (acked_seq == 0)`, replayed `Sample.seq`s are `items = [103, 104]`.
- **`spool-ack-compact-and-corrupt-fail-closed`:** append 3 samples (`Sample.seq = [11, 12, 13]`) under `.strict_fail`, pass 2nd `SpoolMeta.journal_seq` to `ack_up_to(...)`, call `compact_acked()`, reopen under `.strict_fail` -> unacked cursor yields `items = [13]` (`int_output = acked_seq (2)`); flipping byte offset `when.int_arg (50)` in exported bytes and reopening under `.strict_fail` fails `50211` (`.corrupt`, `bool_output = true`).
- **`telemetry-window-mixed-unit-aggregation-and-late`:** `TelemetryWindow` (`canonical_unit = unit_celsius()`, `.good_only`, 10s tumbling, `LatePolicy.fail`): accept `(sensor=1, ch=0, 20.0 C, t=2s)`, `(sensor=1, ch=0, 303.15 K = 30.0 C, t=6s)`, `(sensor=1, ch=1, 80.0 C, t=4s)` (separate channel must not mix into ch=0!), and `(sensor=1, ch=0, 100.0 C, .bad, t=5s)` (filtered); advance watermark to `10s` -> ch=0 window has `int_output = count (2)`, `int_secondary = int(mean) (25)`, `int_tertiary = filtered_quality (1)`, `bool_output = (ch=1 emitted separately with mean == 80.0)`; late sample at `t=3s` fails `50214` (`.conflict`, `err_late_sample`).
- **`telemetry-unset-policy-and-zero-value-rejected`:** `SpoolConfig` with `.unset` loss policy fails `50201` (`.invalid_input`), and zero-value `TelemetrySpool{}.append(s)` fails `int_output = 50202` (`err_uninitialized`).
