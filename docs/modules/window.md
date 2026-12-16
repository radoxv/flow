# Module `flow.window` (`window/`)

- **Import:** `import flow.window`
- **V6 Atlas Surface:** `flow.window` (P2)
- **DAG Layer:** Layer 0 (zero internal `flow.*` imports)
- **External Runtime Imports:** `base.errors`, `base.clock`, `memory`, `kernels`, `kernels.numeric`, `kernels.stats`, `math.bits`, `time`
- **DRIFT Contract:** [`.drift/contracts/flow-window.toml`](../../.drift/contracts/flow-window.toml)

## 1. Responsibilities

1. **Euclidean Window Geometry:** half-open intervals `[start_ns, end_ns)` with
   overflow-checked Euclidean arithmetic across positive, zero, and negative
   UTC nanosecond timestamps (`tumbling_span`, `sliding_spans_into`), including
   `min_i64` timestamp round-trip (`-9223372037s + 145224192ns`).
   Exact sliding span count is `floor((ts - offset) / slide) - floor((ts - offset - size) / slide)`
   (bounded above by `ceil(size / slide)`).
2. **Monotonic Multi-Source Watermarks (`WatermarkTracker`):** per-source
   bounded out-of-orderness tracking backed by a preallocated iterative
   min-segment tree (`2 * P_pow2` nodes, `O(log P)` updates with early-exit,
   0 post-init allocations) using explicit `{valid, val}` leaf nodes plus
   `active_count` and `active_without_wm` counters (handling real `min_i64`,
   `0`, and `max_i64` watermarks without sentinel collisions), with explicit
   `WatermarkOrderPolicy`:
   - `.clamp_monotonic`: clamps candidate per-source watermark non-decreasingly.
   - `.reject_regression`: rejects raw per-source event-time regression
     (`event_ns < source_max_event_ns`) or `advance_source_ns` regression
     atomically with `err_watermark_regression` (`50105`), independent of
     `max_out_of_orderness`.
   - Explicit source idleness (`set_source_idle`): observing an event on an
     idle source reactivates it; reactivating a lagging source keeps its own
     `source_reading(s)` unchanged while the global frontier `current()` never
     regresses (`max(global_prev, min_{active} wm_s)`). If all sources become
     idle after a global watermark was established, `current()` holds
     `global_prev`.
3. **Associative Monoid Aggregators, Two-Stack SWAG, DABA Lite & FiBA:**
   - `StatsAggregate`: zero-heap value wrapper combining `kernels.stats.Moments`
     and `kernels.numeric.Accumulator` (Neumaier compensated sum), staging both
     updates before committing so overflow/NaN under `.reject` leaves state
     unchanged (`sum()` returns `0.0` on empty aggregate; `mean`/`min`/`max`/
     `variance`/`std_dev` fail with `err_empty_window` on empty aggregate).
   - `IntAggregate`: zero-heap checked `i64` monoid (`count`, `sum`, `min`,
     `max`) satisfying exact identity and associativity on representable
     groupings (`err_overflow` atomic on `i64` overflow).
   - `Swag[T]`: bounded Two-Stack Sliding Window Aggregator backed by
     preallocated `memory.Buffer[T]` storage (0 allocations post-init,
     idempotent `destroy()` under `-gc none`) providing `O(1)` amortized
     `push`/`pop` (`<= 3` combines amortized per `(pop, push, query)` cycle,
     or `<= 3 * cycles + W` from an already-filled window of size `W`) and
     `O(1)` worst-case `query` for any total associative semigroup/monoid
     operator `CombineFn[T]` — including non-invertible (`min`, `max`, `gcd`)
     and non-commutative (e.g., 2×2 modular matrices, affine composition)
     operators in exact oldest-to-newest `front_agg ⊗ back_agg` order. `T` and
     all values returned by `combine` must be trivially-copyable, heap-free
     value types (`clear()` and `destroy()` release only raw backing storage
     and do not run element destructors under `-gc none`). Fails closed on
     invalid capacity, nil `combine`, uninitialized state, empty `pop`/`query`
     (`err_empty_window`), and full `push` (`err_limit_exceeded`). Exact
     bit-for-bit parity with a linear fold requires mathematical associativity
     (IEEE-754 `f64` addition is not strictly associative; callers using `f64`
     operators must allow reassociation tolerance). On V 0.5.3 `-gc none`,
     isolate narrow-scalar (`bool`/`u8`/`i32`) `query()`/`pop()` Result unwraps
     into helper functions without `defer` (`vlang/v#33658`).
   - `DabaLite[T]`: bounded de-amortized worst-case `O(1)` Sliding Window
     Aggregator backed by two preallocated `memory.Buffer[T]` rings (`vals`,
     `aggs`; 33% less memory than `Swag[T]`, 0 post-init allocations) providing
     worst-case `<= 1` combine per `pop()`, `<= 2` combines per `push()`, and
     `<= 2` combines per `query()`, eliminating `Swag[T]`'s `O(W)` back-to-front
     transfer spikes on full windows while preserving exact oldest-to-newest
     non-commutative `CombineFn[T]` parity. Same value-type `T`, associativity,
     and narrow-scalar Result-unwrap rules as `Swag[T]`.
   - `Fiba[T]`: bounded Finger B+-Tree Aggregator backed by flat preallocated
     leaf/internal pools (`0` post-init allocations, no fixed-size arrays in
     generic structs) with disjoint left/right finger spines, supporting
     out-of-order `insert(ts_ns, val)` and `evict_timestamp(ts_ns)` in
     `O(log d)` time where `d` is out-of-order distance from the nearest finger
     (amortized `O(1)` for in-order arrivals and left-finger evictions via
     `pop_oldest()`/`evict_before(cutoff_ns)`), `O(1)` worst-case total
     `query()` (`<= 4` combines), and `O(log n)` half-open `query_range(start_ns,
     end_ns)` over arbitrary total associative `CombineFn[T]` operators in exact
     ascending `(ts_ns, insertion_seq)` order. Same value-type `T`,
     associativity, and narrow-scalar Result-unwrap rules as `Swag[T]`.
4. **Windowed Aggregation Engine (`WindowEngine`):** supports `.tumbling`,
   `.sliding` (`0 < slide <= size`), and keyed `.session` (`session_gap > 0`,
   stable monotonic `session_id`, overlapping merge `[s1, e1) ∪ [s2, e2)` iff
   `s1 < e2 && s2 < e1`) across explicit `ClockDomain` (`.event_time` vs
   `.processing_time` via `base.clock.ManualClock` or `base.clock.SystemClock`),
   bounded `max_active_windows`, explicit `allowed_lateness` with
   `is_late_firing`, and explicit `LatePolicy` (`.drop`, `.side_output`, `.fail`).
   Active tumbling/sliding windows are indexed by a fixed-capacity power-of-two
   open-addressing hash table on `(key, start_ns, end_ns)` with backward-shift
   deletion (`<= 0.5` load factor, zero tombstone decay), and free window slots
   across all kinds are allocated via a `[]u64` bitmap using `math.bits.trailing_zeros_64`
   with a lowest-free-word hint (0 post-init hot-path allocations, full
   transactional participation in `accept_events_atomic`).

## 2. Lateness, Emission & Purge Rules

- A window `[start_ns, end_ns)` becomes **ready to emit** when `watermark_ns >= end_ns`
  AND its aggregate is dirty (has received at least one new event since last
  emission).
- A window becomes **permanently sealed** when `watermark_ns >= end_ns + allowed_lateness_ns`
  (checked addition). On `advance_watermark*`, any dirty ready windows are
  emitted once, and then all sealed windows are purged silently (an already-
  emitted unchanged window is **not** re-emitted at purge).
- **Lateness evaluation on arrival:**
  - Tumbling / sliding: a target span `[s, e)` is sealed iff
    `watermark_ns >= e + allowed_lateness_ns`.
    - All spans open (`sealed == 0`): accept into all spans, return `.accepted`.
    - All spans sealed (`open == 0`): apply `LatePolicy` — `.drop`
      (`late_dropped++`, return `.late_dropped`), `.side_output` (append to
      bounded side-output or fail `err_limit_exceeded` atomically,
      `late_side_output++`, return `.late_side_output`), `.fail`
      (`late_failed++`, fail atomically `err_late_data` `50106`).
    - Mixed sliding spans (`sealed > 0 && open > 0`): under `.fail`, preflight
      fails atomically `err_late_data` before mutating any pane; under `.drop`,
      open panes accept (`accepted++`) and `partial_late_panes += u64(sealed)`;
      under `.side_output`, preflight side-output headroom, open panes accept
      (`accepted++`), push one `LateEvent` (`late_side_output++`), and record
      `partial_late_panes += u64(sealed)`.
  - Session: provisional span is `[ts_ns, ts_ns + session_gap_ns)`. If
    `watermark_ns >= ts_ns + session_gap_ns + allowed_lateness_ns`, the event
    is late and obeys `LatePolicy`. Otherwise it merges with overlapping
    unsealed sessions for the same `key`, keeping the minimum `session_id` and
    setting `is_late_firing = true` on subsequent emission if any merged
    constituent had previously emitted.
- Emitted windows in `WindowBatch` are deterministically ordered by ascending
  `(span.end_ns, span.start_ns, key)`. `advance_watermark*` allocates its
  output batch before committing state mutations/purges.

## 3. Error Codes (`50100..50199`)

| Constant | Code | `base.errors.Code` | Condition |
|---|---:|---|---|
| `err_invalid_config` | `50101` | `.invalid_input` | `.unset` policy/kind/domain, invalid size/slide/offset/gap, `slide > size`, `ceil(size/slide) > max_active_windows`, invalid capacities |
| `err_uninitialized` | `50102` | `.invalid_input` | Operation on zero-value struct |
| `err_invalid_timestamp` | `50103` | `.invalid_input` | Invalid/zero `base.clock.Timestamp` or invalid source |
| `err_clock_domain_mismatch` | `50104` | `.invalid_input` | Calling `accept*` on `.processing_time` engine or `accept_at_*clock` on `.event_time` engine |
| `err_watermark_regression` | `50105` | `.conflict` | Watermark regression in `.reject_regression` tracker or `WindowEngine.advance_watermark*` |
| `err_late_data` | `50106` | `.conflict` | Late event rejected atomically under `LatePolicy.fail` |
| `err_limit_exceeded` | `50107` | `.limit_exceeded` | `max_active_windows` or `max_side_output` exceeded |
| `err_invalid_input` | `50108` | `.invalid_input` | Out-of-range source index, index, ddof, or non-finite value under `.reject` |
| `err_overflow` | `50109` | `.invalid_input` | `i64` timestamp, window boundary, or `IntAggregate` arithmetic overflow |
| `err_policy_mismatch` | `50110` | `.conflict` | Merging `StatsAggregate` with mismatched `kernels.NanPolicy` |
| `err_empty_window` | `50111` | `.invalid_input` | Querying `mean`/`min`/`max`/`variance`/`std_dev` on empty aggregate |

## 4. Public API Surface

```v
pub enum WindowKind { unset, tumbling, sliding, session }
pub enum ClockDomain { unset, event_time, processing_time }
pub enum LatePolicy { unset, drop, side_output, fail }
pub enum WatermarkOrderPolicy { unset, clamp_monotonic, reject_regression }
pub enum AcceptStatus { unset, accepted, late_dropped, late_side_output }

pub struct WindowSpan {
pub:
	start_ns i64
	end_ns   i64
}
pub fn (s WindowSpan) is_valid() bool
pub fn (s WindowSpan) contains(ts_ns i64) bool
pub fn (s WindowSpan) duration_ns() !i64
pub fn (s WindowSpan) equals(other WindowSpan) bool
pub fn (s WindowSpan) overlaps(other WindowSpan) bool

pub fn timestamp_to_ns(ts clock.Timestamp) !i64
pub fn ns_to_timestamp(ns i64, source clock.TimeSource) !clock.Timestamp
pub fn tumbling_span(ts_ns i64, size_ns i64, offset_ns i64) !WindowSpan
pub fn sliding_spans_into(ts_ns i64, size_ns i64, slide_ns i64, offset_ns i64, mut dst []WindowSpan) !int

pub struct WatermarkConfig {
pub:
	source_count         int
	max_out_of_orderness time.Duration
	order_policy         WatermarkOrderPolicy
}
pub fn (c WatermarkConfig) validate() !

pub struct WatermarkReading {
pub:
	valid        bool
	watermark_ns i64
}

pub struct WatermarkTracker { ... }
pub fn new_watermark_tracker(cfg WatermarkConfig) !WatermarkTracker
pub fn (mut w WatermarkTracker) observe(source_idx int, event_ts clock.Timestamp) !WatermarkReading
pub fn (mut w WatermarkTracker) observe_ns(source_idx int, event_ns i64) !WatermarkReading
pub fn (mut w WatermarkTracker) advance_source_ns(source_idx int, wm_ns i64) !WatermarkReading
pub fn (mut w WatermarkTracker) set_source_idle(source_idx int, idle bool) !WatermarkReading
pub fn (w &WatermarkTracker) current() ?i64
pub fn (w &WatermarkTracker) source_reading(source_idx int) !WatermarkReading
pub fn (w &WatermarkTracker) source_count() int
pub fn (mut w WatermarkTracker) destroy()

pub struct StatsAggregate { ... }
pub fn new_stats_aggregate(nan_policy kernels.NanPolicy) !StatsAggregate
pub fn (a StatsAggregate) is_valid() bool
pub fn (a StatsAggregate) policy() kernels.NanPolicy
pub fn (a StatsAggregate) count() u64
pub fn (mut a StatsAggregate) add(x f64) !
pub fn (a StatsAggregate) merge(other StatsAggregate) !StatsAggregate
pub fn (a StatsAggregate) sum() !f64
pub fn (a StatsAggregate) mean() !f64
pub fn (a StatsAggregate) min() !f64
pub fn (a StatsAggregate) max() !f64
pub fn (a StatsAggregate) variance(ddof int) !f64
pub fn (a StatsAggregate) std_dev(ddof int) !f64

pub struct IntAggregate { ... }
pub fn new_int_aggregate() IntAggregate
pub fn (a IntAggregate) count() u64
pub fn (a IntAggregate) sum() i64
pub fn (a IntAggregate) min() !i64
pub fn (a IntAggregate) max() !i64
pub fn (mut a IntAggregate) add(x i64) !
pub fn (a IntAggregate) merge(other IntAggregate) !IntAggregate

pub type CombineFn[T] = fn (T, T) T

pub struct SwagConfig {
pub:
	capacity int
}
pub fn (c SwagConfig) validate() !

pub struct Swag[T] { ... }
pub fn new_swag[T](cfg SwagConfig, combine CombineFn[T]) !Swag[T]
pub fn (s &Swag[T]) is_valid() bool
pub fn (s &Swag[T]) len() int
pub fn (s &Swag[T]) cap() int
pub fn (s &Swag[T]) is_empty() bool
pub fn (s &Swag[T]) is_full() bool
pub fn (mut s Swag[T]) push(item T) !
pub fn (mut s Swag[T]) pop() !T
pub fn (s &Swag[T]) query() !T
pub fn (mut s Swag[T]) clear()
pub fn (mut s Swag[T]) destroy()

pub struct DabaLiteConfig {
pub:
	capacity int
}
pub fn (c DabaLiteConfig) validate() !

pub struct DabaLite[T] { ... }
pub fn new_daba_lite[T](cfg DabaLiteConfig, combine CombineFn[T]) !DabaLite[T]
pub fn (d &DabaLite[T]) is_valid() bool
pub fn (d &DabaLite[T]) len() int
pub fn (d &DabaLite[T]) cap() int
pub fn (d &DabaLite[T]) is_empty() bool
pub fn (d &DabaLite[T]) is_full() bool
pub fn (mut d DabaLite[T]) push(item T) !
pub fn (mut d DabaLite[T]) pop() !T
pub fn (d &DabaLite[T]) query() !T
pub fn (mut d DabaLite[T]) clear()
pub fn (mut d DabaLite[T]) destroy()

pub struct FibaConfig {
pub:
	capacity int
}
pub fn (c FibaConfig) validate() !

pub struct FibaEntry[T] {
pub:
	ts_ns i64
	value T
}

pub struct Fiba[T] { ... }
pub fn new_fiba[T](cfg FibaConfig, combine CombineFn[T]) !Fiba[T]
pub fn (f &Fiba[T]) is_valid() bool
pub fn (f &Fiba[T]) len() int
pub fn (f &Fiba[T]) cap() int
pub fn (f &Fiba[T]) is_empty() bool
pub fn (f &Fiba[T]) is_full() bool
pub fn (mut f Fiba[T]) insert(ts_ns i64, val T) !
pub fn (mut f Fiba[T]) pop_oldest() !FibaEntry[T]
pub fn (mut f Fiba[T]) evict_before(cutoff_ns i64) !int
pub fn (mut f Fiba[T]) evict_timestamp(ts_ns i64) !FibaEntry[T]
pub fn (f &Fiba[T]) peek_oldest() !FibaEntry[T]
pub fn (f &Fiba[T]) peek_newest() !FibaEntry[T]
pub fn (f &Fiba[T]) query() !T
pub fn (f &Fiba[T]) query_range(start_ns i64, end_ns i64) !T
pub fn (mut f Fiba[T]) clear()
pub fn (mut f Fiba[T]) destroy()

pub struct WindowConfig {
pub:
	kind               WindowKind
	clock_domain       ClockDomain
	late_policy        LatePolicy
	nan_policy         kernels.NanPolicy
	size               time.Duration
	slide              time.Duration
	offset             time.Duration
	session_gap        time.Duration
	allowed_lateness   time.Duration
	max_active_windows int
	max_side_output    int
}
pub fn (c WindowConfig) validate() !

pub struct WindowResult {
pub:
	key            u64
	session_id     u64
	span           WindowSpan
	stats          StatsAggregate
	is_late_firing bool
}
pub struct LateEvent {
pub:
	key      u64
	event_ns i64
	value    f64
}
pub struct WindowEvent {
pub:
	key      u64
	event_ns i64
	value    f64
}
pub struct WindowBatchAcceptReport {
pub:
	accepted          u64
	late_dropped      u64
	late_side_output  u64
	side_output_added u64
}
pub struct WindowStats {
pub:
	accepted           u64
	late_dropped       u64
	late_side_output   u64
	late_failed        u64
	partial_late_panes u64
	windows_emitted    u64
	late_firings       u64
	windows_purged     u64
}

pub struct WindowBatch { ... }
pub fn (b &WindowBatch) len() int
pub fn (b &WindowBatch) at(index int) !WindowResult
pub fn (mut b WindowBatch) destroy()

pub struct LateEventBatch { ... }
pub fn (b &LateEventBatch) len() int
pub fn (b &LateEventBatch) at(index int) !LateEvent
pub fn (mut b LateEventBatch) destroy()

pub struct WindowEngine { ... }
pub fn new_window_engine(cfg WindowConfig) !WindowEngine
pub fn (mut e WindowEngine) accept(key u64, ts clock.Timestamp, value f64) !AcceptStatus
pub fn (mut e WindowEngine) accept_ns(key u64, ts_ns i64, value f64) !AcceptStatus
pub fn (mut e WindowEngine) accept_events_atomic(events []WindowEvent) !WindowBatchAcceptReport
pub fn (mut e WindowEngine) accept_at_clock(key u64, clk &clock.ManualClock, value f64) !AcceptStatus
pub fn (mut e WindowEngine) accept_at_system_clock(key u64, clk clock.SystemClock, value f64) !AcceptStatus
pub fn (mut e WindowEngine) advance_watermark(wm clock.Timestamp) !WindowBatch
pub fn (mut e WindowEngine) advance_watermark_ns(wm_ns i64) !WindowBatch
pub fn (mut e WindowEngine) flush_all() !WindowBatch
pub fn (mut e WindowEngine) drain_side_output() !LateEventBatch
pub fn (e &WindowEngine) watermark() ?i64
pub fn (e &WindowEngine) is_fully_late_ns(ts_ns i64) !bool
pub fn (e &WindowEngine) active_window_count() int
pub fn (e &WindowEngine) side_output_count() int
pub fn (e &WindowEngine) stats() WindowStats
pub fn (mut e WindowEngine) destroy()
```
