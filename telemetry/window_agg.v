module telemetry

import base.clock
import base.errors
import flow.window
import kernels.units

fn map_window_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		window.err_invalid_config, window.err_clock_domain_mismatch, window.err_policy_mismatch {
			errors.new_literal(err_invalid_config, .invalid_input, 'invalid telemetry window configuration')
		}
		window.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'telemetry window uninitialized')
		}
		window.err_invalid_timestamp {
			errors.new_literal(err_invalid_sample, .invalid_input, 'invalid telemetry timestamp')
		}
		window.err_watermark_regression {
			errors.new_literal(err_watermark_regression, .conflict, 'telemetry watermark regression')
		}
		window.err_late_data {
			errors.new_literal(err_late_sample, .conflict, 'late telemetry sample rejected')
		}
		window.err_limit_exceeded {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'telemetry window limit exceeded')
		}
		window.err_overflow {
			errors.new_literal(err_overflow, .invalid_input, 'telemetry window arithmetic overflow')
		}
		else {
			errors.new_literal(err_invalid_input, .invalid_input, 'telemetry window error')
		}
	}
}

// TelemetryWindowConfig configures a unit-normalized, composite-keyed TelemetryWindow.
pub struct TelemetryWindowConfig {
pub:
	canonical_unit units.Unit
	quality_policy QualityPolicy
	window_config  window.WindowConfig
}

// validate verifies TelemetryWindowConfig, requiring event_time clock domain.
pub fn (c TelemetryWindowConfig) validate() ! {
	if !c.canonical_unit.is_valid() || c.quality_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid telemetry window unit or quality policy')
	}
	if c.window_config.clock_domain != .event_time {
		return errors.new_literal(err_invalid_config, .invalid_input, 'telemetry window requires event_time clock domain')
	}
	c.window_config.validate() or { return map_window_err(err) }
}

// TelemetryWindowResult holds one emitted window aggregate for (sensor_id, channel_id).
pub struct TelemetryWindowResult {
pub:
	sensor_id      u64
	channel_id     u32
	span           window.WindowSpan
	unit           units.Unit
	stats          window.StatsAggregate
	is_late_firing bool
}

// TelemetryBatchReport summarizes TelemetryWindow.accept_batch.
pub struct TelemetryBatchReport {
pub:
	accepted         u64
	filtered_quality u64
	late_dropped     u64
	late_side_output u64
}

// TelemetryWindowStats holds cumulative counters for TelemetryWindow.
pub struct TelemetryWindowStats {
pub:
	filtered_quality u64
	window_stats     window.WindowStats
}

// TelemetryLateEvent represents a late sample routed to side_output.
pub struct TelemetryLateEvent {
pub:
	sensor_id  u64
	channel_id u32
	event_ns   i64
	value      f64
	unit       units.Unit
}

// TelemetryLateEventBatch owns drained TelemetryLateEvents from drain_side_output.
// Single owner; call destroy() idempotently under -gc none.
pub struct TelemetryLateEventBatch {
	initialized bool
mut:
	items []TelemetryLateEvent
}

// len returns the number of late events in b.
pub fn (b &TelemetryLateEventBatch) len() int {
	return if b.initialized { b.items.len } else { 0 }
}

// at returns the TelemetryLateEvent at index.
pub fn (b &TelemetryLateEventBatch) at(index int) !TelemetryLateEvent {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'telemetry late event batch uninitialized')
	}
	if index < 0 || index >= b.items.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'telemetry late event batch index out of bounds')
	}
	return b.items[index]
}

// destroy releases owned items idempotently under -gc none.
pub fn (mut b TelemetryLateEventBatch) destroy() {
	if b.items.cap > 0 {
		unsafe { b.items.free() }
	}
	b = TelemetryLateEventBatch{}
}

// TelemetryWindowBatch owns emitted TelemetryWindowResults.
// Single owner; call destroy() idempotently under -gc none.
pub struct TelemetryWindowBatch {
	initialized bool
mut:
	results []TelemetryWindowResult
}

// len returns the number of emitted results in b.
pub fn (b &TelemetryWindowBatch) len() int {
	return if b.initialized { b.results.len } else { 0 }
}

// at returns the TelemetryWindowResult at index.
pub fn (b &TelemetryWindowBatch) at(index int) !TelemetryWindowResult {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'telemetry window batch uninitialized')
	}
	if index < 0 || index >= b.results.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'telemetry window batch index out of bounds')
	}
	return b.results[index]
}

// destroy releases owned results idempotently under -gc none.
pub fn (mut b TelemetryWindowBatch) destroy() {
	if b.results.cap > 0 {
		unsafe { b.results.free() }
	}
	b = TelemetryWindowBatch{}
}

struct SeriesKey {
	sensor_id  u64
	channel_id u32
}

// TelemetryWindow aggregates unit-normalized Samples keyed by (sensor_id, channel_id).
// Single owner; call destroy() idempotently under -gc none.
pub struct TelemetryWindow {
	cfg TelemetryWindowConfig
mut:
	engine           window.WindowEngine
	keys             []SeriesKey
	key_count        int
	filtered_quality u64
	initialized      bool
}

// new_telemetry_window constructs a validated TelemetryWindow.
pub fn new_telemetry_window(cfg TelemetryWindowConfig) !TelemetryWindow {
	cfg.validate()!
	eng := window.new_window_engine(cfg.window_config) or { return map_window_err(err) }
	keys := []SeriesKey{cap: 16}
	return TelemetryWindow{
		cfg:         cfg
		engine:      eng
		keys:        keys
		key_count:   0
		initialized: true
	}
}

fn (tw &TelemetryWindow) find_series_key(sensor_id u64, channel_id u32) int {
	for i := 0; i < tw.key_count; i++ {
		if tw.keys[i].sensor_id == sensor_id && tw.keys[i].channel_id == channel_id {
			return i
		}
	}
	return -1
}

fn (mut tw TelemetryWindow) insert_series_key(sensor_id u64, channel_id u32) u64 {
	existing := tw.find_series_key(sensor_id, channel_id)
	if existing >= 0 {
		return u64(existing)
	}
	if tw.key_count < tw.keys.len {
		idx := tw.key_count
		tw.keys[idx] = SeriesKey{
			sensor_id:  sensor_id
			channel_id: channel_id
		}
		tw.key_count++
		return u64(idx)
	}
	if tw.keys.len < tw.keys.cap {
		idx := tw.keys.len
		tw.keys << SeriesKey{
			sensor_id:  sensor_id
			channel_id: channel_id
		}
		tw.key_count++
		return u64(idx)
	}
	new_cap := if tw.keys.cap == 0 { 16 } else { tw.keys.cap * 2 }
	mut next := []SeriesKey{len: tw.key_count + 1, cap: new_cap}
	for i := 0; i < tw.key_count; i++ {
		next[i] = tw.keys[i]
	}
	idx := tw.key_count
	next[idx] = SeriesKey{
		sensor_id:  sensor_id
		channel_id: channel_id
	}
	if tw.keys.cap > 0 {
		unsafe { tw.keys.free() }
	}
	tw.keys = next
	tw.key_count++
	return u64(idx)
}

fn map_window_accept_status(st window.AcceptStatus) TelemetryAcceptStatus {
	return match st {
		.accepted { TelemetryAcceptStatus.accepted }
		.late_dropped { TelemetryAcceptStatus.late_dropped }
		.late_side_output { TelemetryAcceptStatus.late_side_output }
		.unset { TelemetryAcceptStatus.unset }
	}
}

// accept_sample validates, converts to canonical_unit, filters by quality_policy,
// and ingests s under composite key (s.sensor_id, s.channel_id).
pub fn (mut tw TelemetryWindow) accept_sample(s Sample) !TelemetryAcceptStatus {
	if !tw.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'telemetry window uninitialized')
	}
	conv := s.convert(tw.cfg.canonical_unit)!
	if !quality_admitted(tw.cfg.quality_policy, conv.quality) {
		tw.filtered_quality++
		return .filtered_quality
	}
	prev_key_count := tw.key_count
	key_u64 := tw.insert_series_key(conv.sensor_id, conv.channel_id)
	st := tw.engine.accept(key_u64, conv.ts, conv.quantity.value()) or {
		tw.key_count = prev_key_count
		return map_window_err(err)
	}
	if st == .late_dropped {
		tw.key_count = prev_key_count
	}
	return map_window_accept_status(st)
}

// Isolated narrow-scalar Result unwrap per mem-narrow-result-leak.
fn engine_is_fully_late_ns(e &window.WindowEngine, ts_ns i64) !int {
	is_late := e.is_fully_late_ns(ts_ns) or { return map_window_err(err) }
	return if is_late { 1 } else { 0 }
}

// accept_batch preflights dimensional compatibility and ingests every sample in b atomically.
pub fn (mut tw TelemetryWindow) accept_batch(b &SampleBatch) !TelemetryBatchReport {
	if !tw.initialized || !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'telemetry window or sample batch uninitialized')
	}
	if !b.unit().dimension().equals(tw.cfg.canonical_unit.dimension()) {
		return errors.new_literal(err_dimension_mismatch, .invalid_input, 'sample batch dimension mismatch')
	}
	n := b.len()
	if n == 0 {
		return TelemetryBatchReport{}
	}
	orig_key_count := tw.key_count
	mut events := []window.WindowEvent{cap: n}
	defer {
		if events.cap > 0 {
			unsafe { events.free() }
		}
	}
	mut batch_filtered := u64(0)
	for i := 0; i < n; i++ {
		s := b.at(i)!
		conv := s.convert(tw.cfg.canonical_unit) or {
			tw.key_count = orig_key_count
			return err
		}
		if !quality_admitted(tw.cfg.quality_policy, conv.quality) {
			batch_filtered++
			continue
		}
		ts_ns := conv.timestamp_ns() or {
			tw.key_count = orig_key_count
			return err
		}
		mut key_u64 := u64(0)
		mut skip_intern := false
		if tw.cfg.window_config.late_policy == .drop {
			late_flag := engine_is_fully_late_ns(&tw.engine, ts_ns) or {
				tw.key_count = orig_key_count
				return err
			}
			skip_intern = late_flag == 1
		}
		if !skip_intern {
			key_u64 = tw.insert_series_key(conv.sensor_id, conv.channel_id)
		}
		events << window.WindowEvent{
			key:      key_u64
			event_ns: ts_ns
			value:    conv.quantity.value()
		}
	}
	wrep := tw.engine.accept_events_atomic(events) or {
		tw.key_count = orig_key_count
		return map_window_err(err)
	}
	tw.filtered_quality += batch_filtered
	return TelemetryBatchReport{
		accepted:         wrep.accepted
		filtered_quality: batch_filtered
		late_dropped:     wrep.late_dropped
		late_side_output: wrep.side_output_added
	}
}

fn (tw &TelemetryWindow) wrap_window_batch(mut wb window.WindowBatch) !TelemetryWindowBatch {
	defer {
		wb.destroy()
	}
	n := wb.len()
	mut results := []TelemetryWindowResult{len: n, cap: n}
	mut ok := false
	defer {
		if !ok {
			unsafe { results.free() }
		}
	}
	for i := 0; i < n; i++ {
		wr := wb.at(i) or { return map_window_err(err) }
		idx := int(wr.key)
		if idx < 0 || idx >= tw.key_count {
			return errors.new_literal(err_invalid_input, .invalid_input, 'unknown telemetry series key')
		}
		sk := tw.keys[idx]
		results[i] = TelemetryWindowResult{
			sensor_id:      sk.sensor_id
			channel_id:     sk.channel_id
			span:           wr.span
			unit:           tw.cfg.canonical_unit
			stats:          wr.stats
			is_late_firing: wr.is_late_firing
		}
	}
	ok = true
	return TelemetryWindowBatch{
		initialized: true
		results:     results
	}
}

// advance_watermark advances the event-time watermark and returns emitted windows.
pub fn (mut tw TelemetryWindow) advance_watermark(wm clock.Timestamp) !TelemetryWindowBatch {
	if !tw.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'telemetry window uninitialized')
	}
	mut wb := tw.engine.advance_watermark(wm) or { return map_window_err(err) }
	return tw.wrap_window_batch(mut wb)
}

// flush_all emits all remaining active windows.
pub fn (mut tw TelemetryWindow) flush_all() !TelemetryWindowBatch {
	if !tw.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'telemetry window uninitialized')
	}
	mut wb := tw.engine.flush_all() or { return map_window_err(err) }
	return tw.wrap_window_batch(mut wb)
}

// drain_side_output drains late events captured under window.LatePolicy.side_output.
pub fn (mut tw TelemetryWindow) drain_side_output() !TelemetryLateEventBatch {
	if !tw.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'telemetry window uninitialized')
	}
	mut wb := tw.engine.drain_side_output() or { return map_window_err(err) }
	defer {
		wb.destroy()
	}
	n := wb.len()
	mut items := []TelemetryLateEvent{len: n, cap: n}
	mut ok := false
	defer {
		if !ok && items.cap > 0 {
			unsafe { items.free() }
		}
	}
	for i := 0; i < n; i++ {
		ev := wb.at(i) or { return map_window_err(err) }
		idx := int(ev.key)
		if idx < 0 || idx >= tw.key_count {
			return errors.new_literal(err_invalid_input, .invalid_input, 'unknown telemetry series key')
		}
		sk := tw.keys[idx]
		items[i] = TelemetryLateEvent{
			sensor_id:  sk.sensor_id
			channel_id: sk.channel_id
			event_ns:   ev.event_ns
			value:      ev.value
			unit:       tw.cfg.canonical_unit
		}
	}
	ok = true
	return TelemetryLateEventBatch{
		initialized: true
		items:       items
	}
}

// stats returns cumulative TelemetryWindowStats.
pub fn (tw &TelemetryWindow) stats() TelemetryWindowStats {
	if !tw.initialized {
		return TelemetryWindowStats{}
	}
	return TelemetryWindowStats{
		filtered_quality: tw.filtered_quality
		window_stats:     tw.engine.stats()
	}
}

// destroy releases all owned resources idempotently under -gc none.
pub fn (mut tw TelemetryWindow) destroy() {
	if !tw.initialized {
		return
	}
	tw.initialized = false
	tw.engine.destroy()
	if tw.keys.cap > 0 {
		unsafe { tw.keys.free() }
	}
	tw.keys = []SeriesKey{}
	tw.key_count = 0
}
