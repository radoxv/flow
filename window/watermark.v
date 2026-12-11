module window

import base.clock
import base.errors
import time

// WatermarkOrderPolicy controls how WatermarkTracker handles out-of-order regressions.
pub enum WatermarkOrderPolicy {
	unset
	clamp_monotonic
	reject_regression
}

// WatermarkConfig configures a multi-source WatermarkTracker.
pub struct WatermarkConfig {
pub:
	source_count         int
	max_out_of_orderness time.Duration
	order_policy         WatermarkOrderPolicy
}

// validate verifies source_count > 0, max_out_of_orderness >= 0, and non-unset order_policy.
pub fn (c WatermarkConfig) validate() ! {
	if c.source_count <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'source_count must be positive')
	}
	if i64(c.max_out_of_orderness) < 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_out_of_orderness must be non-negative')
	}
	if c.order_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'unset watermark order policy')
	}
}

// WatermarkReading reports whether a watermark is established and its nanosecond frontier.
pub struct WatermarkReading {
pub:
	valid        bool
	watermark_ns i64
}

struct WatermarkSourceState {
mut:
	has_event    bool
	idle         bool
	max_event_ns i64
	has_wm       bool
	wm_ns        i64
}

// WatermarkTracker tracks monotonic multi-source watermarks with explicit idleness.
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct WatermarkTracker {
	cfg WatermarkConfig
mut:
	initialized  bool
	has_global   bool
	global_wm_ns i64
	sources      []WatermarkSourceState
}

// new_watermark_tracker constructs a validated WatermarkTracker.
pub fn new_watermark_tracker(cfg WatermarkConfig) !WatermarkTracker {
	cfg.validate()!
	sources := []WatermarkSourceState{len: cfg.source_count, cap: cfg.source_count}
	return WatermarkTracker{
		cfg:         cfg
		initialized: true
		sources:     sources
	}
}

fn (w &WatermarkTracker) is_valid() bool {
	return w.initialized && w.cfg.source_count > 0 && w.sources.len == w.cfg.source_count
}

fn (mut w WatermarkTracker) recompute_global() {
	mut active_count := 0
	mut min_wm := i64(0)
	mut first := true
	for i := 0; i < w.sources.len; i++ {
		if w.sources[i].idle {
			continue
		}
		active_count++
		if !w.sources[i].has_wm {
			return
		}
		if first || w.sources[i].wm_ns < min_wm {
			min_wm = w.sources[i].wm_ns
			first = false
		}
	}
	if active_count == 0 {
		return
	}
	if !w.has_global || min_wm > w.global_wm_ns {
		w.global_wm_ns = min_wm
		w.has_global = true
	}
}

// observe records an event Timestamp on source_idx.
pub fn (mut w WatermarkTracker) observe(source_idx int, event_ts clock.Timestamp) !WatermarkReading {
	if !w.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized watermark tracker')
	}
	ns := timestamp_to_ns(event_ts)!
	return w.observe_ns(source_idx, ns)
}

// observe_ns records an event nanosecond timestamp on source_idx (error-atomic).
pub fn (mut w WatermarkTracker) observe_ns(source_idx int, event_ns i64) !WatermarkReading {
	if !w.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized watermark tracker')
	}
	if source_idx < 0 || source_idx >= w.sources.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'source_idx out of range')
	}
	cand_wm := checked_sub_i64(event_ns, i64(w.cfg.max_out_of_orderness))!
	if w.cfg.order_policy == .reject_regression && w.sources[source_idx].has_event
		&& event_ns < w.sources[source_idx].max_event_ns {
		return errors.new_literal(err_watermark_regression, .conflict, 'event timestamp regressed')
	}
	w.sources[source_idx].idle = false
	if !w.sources[source_idx].has_event || event_ns > w.sources[source_idx].max_event_ns {
		w.sources[source_idx].max_event_ns = event_ns
		w.sources[source_idx].has_event = true
	}
	if !w.sources[source_idx].has_wm || cand_wm > w.sources[source_idx].wm_ns {
		w.sources[source_idx].wm_ns = cand_wm
		w.sources[source_idx].has_wm = true
	}
	w.recompute_global()
	return WatermarkReading{
		valid:        w.has_global
		watermark_ns: w.global_wm_ns
	}
}

// advance_source_ns explicitly advances source_idx's watermark to wm_ns (error-atomic).
pub fn (mut w WatermarkTracker) advance_source_ns(source_idx int, wm_ns i64) !WatermarkReading {
	if !w.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized watermark tracker')
	}
	if source_idx < 0 || source_idx >= w.sources.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'source_idx out of range')
	}
	if w.cfg.order_policy == .reject_regression && w.sources[source_idx].has_wm
		&& wm_ns < w.sources[source_idx].wm_ns {
		return errors.new_literal(err_watermark_regression, .conflict, 'source watermark regressed')
	}
	w.sources[source_idx].idle = false
	if !w.sources[source_idx].has_wm || wm_ns > w.sources[source_idx].wm_ns {
		w.sources[source_idx].wm_ns = wm_ns
		w.sources[source_idx].has_wm = true
	}
	w.recompute_global()
	return WatermarkReading{
		valid:        w.has_global
		watermark_ns: w.global_wm_ns
	}
}

// set_source_idle marks source_idx idle or active without altering its own watermark reading.
pub fn (mut w WatermarkTracker) set_source_idle(source_idx int, idle bool) !WatermarkReading {
	if !w.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized watermark tracker')
	}
	if source_idx < 0 || source_idx >= w.sources.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'source_idx out of range')
	}
	w.sources[source_idx].idle = idle
	w.recompute_global()
	return WatermarkReading{
		valid:        w.has_global
		watermark_ns: w.global_wm_ns
	}
}

// current returns the global monotonic watermark frontier, or none if not yet established.
pub fn (w &WatermarkTracker) current() ?i64 {
	if !w.is_valid() || !w.has_global {
		return none
	}
	return w.global_wm_ns
}

// source_reading returns the current watermark reading for source_idx.
pub fn (w &WatermarkTracker) source_reading(source_idx int) !WatermarkReading {
	if !w.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized watermark tracker')
	}
	if source_idx < 0 || source_idx >= w.sources.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'source_idx out of range')
	}
	return WatermarkReading{
		valid:        w.sources[source_idx].has_wm
		watermark_ns: w.sources[source_idx].wm_ns
	}
}

// source_count returns the number of configured sources (0 on uninitialized/destroyed).
pub fn (w &WatermarkTracker) source_count() int {
	if !w.is_valid() {
		return 0
	}
	return w.sources.len
}

// destroy releases owned source state idempotently under -gc none.
pub fn (mut w WatermarkTracker) destroy() {
	if w.sources.cap > 0 {
		unsafe { w.sources.free() }
	}
	w = WatermarkTracker{}
}
