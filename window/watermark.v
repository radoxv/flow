module window

import base.clock
import base.errors
import memory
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

struct WatermarkTreeNode {
mut:
	valid bool
	val   i64
}

@[inline]
fn combine_wm_nodes(a WatermarkTreeNode, b WatermarkTreeNode) WatermarkTreeNode {
	if !a.valid {
		return b
	}
	if !b.valid {
		return a
	}
	return if a.val <= b.val { a } else { b }
}

fn compute_tree_leaf_base(source_count int) !int {
	if source_count <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'source_count must be positive')
	}
	target := u64(source_count)
	mut base := u64(1)
	for base < target {
		if base > u64(max_int) / u64(4) {
			return errors.new_literal(err_overflow, .invalid_input, 'watermark tree size overflow')
		}
		base <<= 1
	}
	if base > u64(max_int) / u64(2) {
		return errors.new_literal(err_overflow, .invalid_input, 'watermark tree size overflow')
	}
	return int(base)
}

// WatermarkTracker tracks monotonic multi-source watermarks with explicit idleness.
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct WatermarkTracker {
	cfg WatermarkConfig
mut:
	initialized       bool
	has_global        bool
	global_wm_ns      i64
	active_count      int
	active_without_wm int
	leaf_base         int
	sources           []WatermarkSourceState
	tree              []WatermarkTreeNode
}

fn check_watermark_alloc_bounds(source_count int, tree_len int) ! {
	if !memory.check_array_metadata_cap(source_count, u64(sizeof(WatermarkSourceState))) {
		return errors.new_literal(err_overflow, .invalid_input, 'watermark source table allocation size overflow')
	}
	if !memory.check_array_metadata_cap(tree_len, u64(sizeof(WatermarkTreeNode))) {
		return errors.new_literal(err_overflow, .invalid_input, 'watermark tree allocation size overflow')
	}
}

// new_watermark_tracker constructs a validated WatermarkTracker.
pub fn new_watermark_tracker(cfg WatermarkConfig) !WatermarkTracker {
	cfg.validate()!
	leaf_base := compute_tree_leaf_base(cfg.source_count)!
	tree_len := leaf_base * 2
	check_watermark_alloc_bounds(cfg.source_count, tree_len)!
	sources := []WatermarkSourceState{len: cfg.source_count, cap: cfg.source_count}
	tree := []WatermarkTreeNode{len: tree_len, cap: tree_len}
	return WatermarkTracker{
		cfg:               cfg
		initialized:       true
		active_count:      cfg.source_count
		active_without_wm: cfg.source_count
		leaf_base:         leaf_base
		sources:           sources
		tree:              tree
	}
}

fn (w &WatermarkTracker) is_valid() bool {
	return w.initialized && w.cfg.source_count > 0 && w.sources.len == w.cfg.source_count
		&& w.leaf_base >= w.cfg.source_count && w.tree.len == w.leaf_base * 2
}

fn (mut w WatermarkTracker) update_source_and_global(source_idx int, old_idle bool, old_has_wm bool) {
	s := w.sources[source_idx]
	was_active := !old_idle
	now_active := !s.idle
	if was_active && !now_active {
		w.active_count--
	} else if !was_active && now_active {
		w.active_count++
	}
	was_active_no_wm := !old_idle && !old_has_wm
	now_active_no_wm := !s.idle && !s.has_wm
	if was_active_no_wm && !now_active_no_wm {
		w.active_without_wm--
	} else if !was_active_no_wm && now_active_no_wm {
		w.active_without_wm++
	}
	leaf := if !s.idle && s.has_wm {
		WatermarkTreeNode{
			valid: true
			val:   s.wm_ns
		}
	} else {
		WatermarkTreeNode{}
	}
	mut pos := w.leaf_base + source_idx
	if w.tree[pos].valid != leaf.valid || w.tree[pos].val != leaf.val {
		w.tree[pos] = leaf
		for pos > 1 {
			pos >>= 1
			left := pos * 2
			merged := combine_wm_nodes(w.tree[left], w.tree[left + 1])
			if w.tree[pos].valid == merged.valid && w.tree[pos].val == merged.val {
				break
			}
			w.tree[pos] = merged
		}
	}
	if w.active_count > 0 && w.active_without_wm == 0 && w.tree[1].valid {
		min_wm := w.tree[1].val
		if !w.has_global || min_wm > w.global_wm_ns {
			w.global_wm_ns = min_wm
			w.has_global = true
		}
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
	old_idle := w.sources[source_idx].idle
	old_has_wm := w.sources[source_idx].has_wm
	w.sources[source_idx].idle = false
	if !w.sources[source_idx].has_event || event_ns > w.sources[source_idx].max_event_ns {
		w.sources[source_idx].max_event_ns = event_ns
		w.sources[source_idx].has_event = true
	}
	if !w.sources[source_idx].has_wm || cand_wm > w.sources[source_idx].wm_ns {
		w.sources[source_idx].wm_ns = cand_wm
		w.sources[source_idx].has_wm = true
	}
	w.update_source_and_global(source_idx, old_idle, old_has_wm)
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
	old_idle := w.sources[source_idx].idle
	old_has_wm := w.sources[source_idx].has_wm
	w.sources[source_idx].idle = false
	if !w.sources[source_idx].has_wm || wm_ns > w.sources[source_idx].wm_ns {
		w.sources[source_idx].wm_ns = wm_ns
		w.sources[source_idx].has_wm = true
	}
	w.update_source_and_global(source_idx, old_idle, old_has_wm)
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
	old_idle := w.sources[source_idx].idle
	old_has_wm := w.sources[source_idx].has_wm
	w.sources[source_idx].idle = idle
	w.update_source_and_global(source_idx, old_idle, old_has_wm)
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

// destroy releases owned source and tree state idempotently under -gc none.
pub fn (mut w WatermarkTracker) destroy() {
	if w.sources.cap > 0 {
		unsafe { w.sources.free() }
	}
	if w.tree.cap > 0 {
		unsafe { w.tree.free() }
	}
	w = WatermarkTracker{}
}
