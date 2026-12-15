// Module window provides Euclidean tumbling/sliding/session window geometry,
// monotonic multi-source watermarks, zero-heap monoid aggregators, and a bounded
// WindowEngine with explicit clock domains, allowed lateness, and LatePolicy.
module window

import base.clock
import base.errors
import kernels
import math.bits
import memory
import time

// Local stable error codes for module flow.window (50100..50199).
pub const err_invalid_config = 50101
pub const err_uninitialized = 50102
pub const err_invalid_timestamp = 50103
pub const err_clock_domain_mismatch = 50104
pub const err_watermark_regression = 50105
pub const err_late_data = 50106
pub const err_limit_exceeded = 50107
pub const err_invalid_input = 50108
pub const err_overflow = 50109
pub const err_policy_mismatch = 50110
pub const err_empty_window = 50111

// WindowKind selects the window assignment geometry. Zero value .unset fails closed.
pub enum WindowKind {
	unset
	tumbling
	sliding
	session
}

// ClockDomain separates event-time and processing-time ingestion. Zero value .unset fails closed.
pub enum ClockDomain {
	unset
	event_time
	processing_time
}

// LatePolicy controls handling of events arriving after end + allowed_lateness. Zero value .unset fails closed.
pub enum LatePolicy {
	unset
	drop
	side_output
	fail
}

// AcceptStatus reports the outcome of accepting an event into WindowEngine.
pub enum AcceptStatus {
	unset
	accepted
	late_dropped
	late_side_output
}

// WindowSpan represents a half-open nanosecond interval [start_ns, end_ns).
pub struct WindowSpan {
pub:
	start_ns i64
	end_ns   i64
}

// is_valid reports whether s is a non-empty half-open interval (start_ns < end_ns).
pub fn (s WindowSpan) is_valid() bool {
	return s.start_ns < s.end_ns
}

// contains reports whether ts_ns lies in [start_ns, end_ns).
pub fn (s WindowSpan) contains(ts_ns i64) bool {
	return s.is_valid() && ts_ns >= s.start_ns && ts_ns < s.end_ns
}

// duration_ns returns end_ns - start_ns, failing with err_invalid_input on invalid span or err_overflow on i64 overflow.
pub fn (s WindowSpan) duration_ns() !i64 {
	if !s.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid window span')
	}
	return checked_sub_i64(s.end_ns, s.start_ns)
}

// equals reports whether s and other have identical start_ns and end_ns.
pub fn (s WindowSpan) equals(other WindowSpan) bool {
	return s.start_ns == other.start_ns && s.end_ns == other.end_ns
}

// overlaps reports whether two valid half-open spans share at least one nanosecond.
pub fn (s WindowSpan) overlaps(other WindowSpan) bool {
	return s.is_valid() && other.is_valid() && s.start_ns < other.end_ns && other.start_ns < s.end_ns
}

fn checked_add_i64(a i64, b i64) !i64 {
	if b > 0 && a > max_i64 - b {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 addition overflow')
	}
	if b < 0 && a < min_i64 - b {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 addition underflow')
	}
	return a + b
}

fn checked_sub_i64(a i64, b i64) !i64 {
	if b < 0 && a > max_i64 + b {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 subtraction overflow')
	}
	if b > 0 && a < min_i64 + b {
		return errors.new_literal(err_overflow, .invalid_input, 'i64 subtraction underflow')
	}
	return a - b
}

fn is_window_sealed(end_ns i64, allowed_lateness i64, wm_ns i64) bool {
	if allowed_lateness > 0 && end_ns > max_i64 - allowed_lateness {
		return false
	}
	return wm_ns >= end_ns + allowed_lateness
}

const min_i64_sec = i64(-9223372037)
const min_i64_nsec = i64(145224192)
const max_i64_sec = i64(9223372036)
const max_i64_nsec = i64(854775807)
const ns_per_sec = i64(1_000_000_000)

// timestamp_to_ns converts a validated clock.Timestamp to UTC epoch nanoseconds,
// supporting exact min_i64 (-9223372037s + 145224192ns) and failing with err_overflow outside i64.
pub fn timestamp_to_ns(ts clock.Timestamp) !i64 {
	if !ts.is_valid() {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid timestamp')
	}
	sec := ts.unix_seconds()
	nsec := i64(ts.nanoseconds())
	if sec < min_i64_sec || (sec == min_i64_sec && nsec < min_i64_nsec) {
		return errors.new_literal(err_overflow, .invalid_input, 'timestamp underflows i64 nanoseconds')
	}
	if sec > max_i64_sec || (sec == max_i64_sec && nsec > max_i64_nsec) {
		return errors.new_literal(err_overflow, .invalid_input, 'timestamp overflows i64 nanoseconds')
	}
	if sec == min_i64_sec {
		return (sec + 1) * ns_per_sec + (nsec - ns_per_sec)
	}
	return sec * ns_per_sec + nsec
}

// ns_to_timestamp converts UTC epoch nanoseconds to a clock.Timestamp using Euclidean floor division.
pub fn ns_to_timestamp(ns i64, source clock.TimeSource) !clock.Timestamp {
	if source == .unset {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'unset time source')
	}
	mut sec := ns / ns_per_sec
	mut rem := ns % ns_per_sec
	if rem < 0 {
		rem += ns_per_sec
		sec -= 1
	}
	return clock.new_timestamp(sec, int(rem), 0, .utc_z, 9, source) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid timestamp')
	}
}

// tumbling_span computes the half-open Euclidean tumbling window [start_ns, end_ns) containing ts_ns.
pub fn tumbling_span(ts_ns i64, size_ns i64, offset_ns i64) !WindowSpan {
	if size_ns <= 0 || offset_ns < 0 || offset_ns >= size_ns {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid tumbling window geometry')
	}
	mut rem := ts_ns % size_ns
	if rem < 0 {
		rem += size_ns
	}
	delta := if rem >= offset_ns { rem - offset_ns } else { rem + (size_ns - offset_ns) }
	start_ns := checked_sub_i64(ts_ns, delta)!
	end_ns := checked_add_i64(start_ns, size_ns)!
	return WindowSpan{
		start_ns: start_ns
		end_ns:   end_ns
	}
}

// sliding_spans_into computes all half-open Euclidean sliding spans containing ts_ns in ascending
// start_ns order, writing them into dst[0..count] and returning count (error-atomic).
pub fn sliding_spans_into(ts_ns i64, size_ns i64, slide_ns i64, offset_ns i64, mut dst []WindowSpan) !int {
	if size_ns <= 0 || slide_ns <= 0 || slide_ns > size_ns || offset_ns < 0
		|| offset_ns >= slide_ns {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid sliding window geometry')
	}
	mut rem := ts_ns % slide_ns
	if rem < 0 {
		rem += slide_ns
	}
	delta := if rem >= offset_ns { rem - offset_ns } else { rem + (slide_ns - offset_ns) }
	last_start := checked_sub_i64(ts_ns, delta)!
	rem_budget := size_ns - delta
	count_i64 := 1 + (rem_budget - 1) / slide_ns
	if count_i64 > i64(dst.len) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'destination slice too small for sliding spans')
	}
	count := int(count_i64)
	// Preflight representability of every span before mutating dst.
	mut cur_start := last_start
	for m := 0; m < count; m++ {
		if m > 0 {
			cur_start = checked_sub_i64(cur_start, slide_ns)!
		}
		_ = checked_add_i64(cur_start, size_ns)!
	}
	// Write spans in ascending start_ns order.
	mut write_start := last_start
	for m := 0; m < count; m++ {
		if m > 0 {
			write_start -= slide_ns
		}
		dst[count - 1 - m] = WindowSpan{
			start_ns: write_start
			end_ns:   write_start + size_ns
		}
	}
	return count
}

// WindowConfig configures a WindowEngine.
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

// validate checks all WindowConfig invariants and bounds.
pub fn (c WindowConfig) validate() ! {
	if c.kind == .unset || c.clock_domain == .unset || c.late_policy == .unset
		|| c.nan_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'unset window configuration enum')
	}
	if i64(c.allowed_lateness) < 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'negative allowed_lateness')
	}
	if c.max_active_windows <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_active_windows must be positive')
	}
	if c.late_policy == .side_output && c.max_side_output <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_side_output must be positive for side_output policy')
	}
	if c.max_side_output < 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'negative max_side_output')
	}
	match c.kind {
		.tumbling {
			sz := i64(c.size)
			off := i64(c.offset)
			if sz <= 0 || off < 0 || off >= sz {
				return errors.new_literal(err_invalid_config, .invalid_input, 'invalid tumbling window size or offset')
			}
		}
		.sliding {
			sz := i64(c.size)
			sl := i64(c.slide)
			off := i64(c.offset)
			if sz <= 0 || sl <= 0 || sl > sz || off < 0 || off >= sl {
				return errors.new_literal(err_invalid_config, .invalid_input, 'invalid sliding window parameters')
			}
			max_panes := 1 + (sz - 1) / sl
			if max_panes > i64(c.max_active_windows) {
				return errors.new_literal(err_invalid_config, .invalid_input, 'max_active_windows smaller than sliding pane count')
			}
		}
		.session {
			if i64(c.session_gap) <= 0 {
				return errors.new_literal(err_invalid_config, .invalid_input, 'session_gap must be positive')
			}
		}
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'unset window kind')
		}
	}
}

// WindowResult holds a single emitted window aggregate.
pub struct WindowResult {
pub:
	key            u64
	session_id     u64
	span           WindowSpan
	stats          StatsAggregate
	is_late_firing bool
}

// LateEvent captures a rejected late sample under LatePolicy.side_output.
pub struct LateEvent {
pub:
	key      u64
	event_ns i64
	value    f64
}

// WindowEvent represents a single event-time sample for atomic batch ingestion.
pub struct WindowEvent {
pub:
	key      u64
	event_ns i64
	value    f64
}

// WindowBatchAcceptReport summarizes an atomic batch ingestion into WindowEngine.
pub struct WindowBatchAcceptReport {
pub:
	accepted          u64
	late_dropped      u64
	late_side_output  u64
	side_output_added u64
}

// WindowStats holds cumulative diagnostic counters for WindowEngine.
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

// WindowBatch owns emitted WindowResults from advance_watermark* or flush_all.
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct WindowBatch {
	initialized bool
mut:
	results []WindowResult
}

// len returns the number of emitted windows in b.
pub fn (b &WindowBatch) len() int {
	if !b.initialized {
		return 0
	}
	return b.results.len
}

// at returns the WindowResult at index.
pub fn (b &WindowBatch) at(index int) !WindowResult {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window batch')
	}
	if index < 0 || index >= b.results.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'window batch index out of range')
	}
	return b.results[index]
}

// destroy releases owned results idempotently under -gc none.
pub fn (mut b WindowBatch) destroy() {
	if b.results.cap > 0 {
		unsafe { b.results.free() }
	}
	b = WindowBatch{}
}

// LateEventBatch owns drained LateEvents from drain_side_output.
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct LateEventBatch {
	initialized bool
mut:
	events []LateEvent
}

// len returns the number of late events in b.
pub fn (b &LateEventBatch) len() int {
	if !b.initialized {
		return 0
	}
	return b.events.len
}

// at returns the LateEvent at index.
pub fn (b &LateEventBatch) at(index int) !LateEvent {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized late event batch')
	}
	if index < 0 || index >= b.events.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'late event batch index out of range')
	}
	return b.events[index]
}

// destroy releases owned events idempotently under -gc none.
pub fn (mut b LateEventBatch) destroy() {
	if b.events.cap > 0 {
		unsafe { b.events.free() }
	}
	b = LateEventBatch{}
}

struct ActiveWindow {
mut:
	used           bool
	key            u64
	session_id     u64
	span           WindowSpan
	stats          StatsAggregate
	dirty          bool
	has_emitted    bool
	is_late_firing bool
}

fn result_less(a WindowResult, b WindowResult) bool {
	if a.span.end_ns != b.span.end_ns {
		return a.span.end_ns < b.span.end_ns
	}
	if a.span.start_ns != b.span.start_ns {
		return a.span.start_ns < b.span.start_ns
	}
	return a.key < b.key
}

fn sift_down_results(mut a []WindowResult, start int, end int) {
	mut root := start
	for root * 2 + 1 <= end {
		mut child := root * 2 + 1
		mut swap_idx := root
		if result_less(a[swap_idx], a[child]) {
			swap_idx = child
		}
		if child + 1 <= end && result_less(a[swap_idx], a[child + 1]) {
			swap_idx = child + 1
		}
		if swap_idx == root {
			return
		}
		tmp := a[root]
		a[root] = a[swap_idx]
		a[swap_idx] = tmp
		root = swap_idx
	}
}

fn sort_results_in_place(mut a []WindowResult) {
	if a.len <= 1 {
		return
	}
	mut start := (a.len - 2) / 2
	for start >= 0 {
		sift_down_results(mut a, start, a.len - 1)
		start--
	}
	mut end := a.len - 1
	for end > 0 {
		tmp := a[end]
		a[end] = a[0]
		a[0] = tmp
		end--
		sift_down_results(mut a, 0, end)
	}
}

fn mix_u64(x u64) u64 {
	mut z := x + u64(0x9e3779b97f4a7c15)
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	return z ^ (z >> 31)
}

fn hash_window_key(key u64, sp WindowSpan) u64 {
	h1 := mix_u64(key)
	h2 := mix_u64(u64(sp.start_ns) ^ (h1 * u64(0x9e3779b97f4a7c15)))
	return mix_u64(u64(sp.end_ns) ^ (h2 * u64(0x9e3779b97f4a7c15)))
}

fn bitmap_word_count(max_active int) int {
	return ((max_active - 1) / 64) + 1
}

fn reset_free_bitmap(mut bm []u64, max_active int) {
	if bm.len == 0 {
		return
	}
	last := bm.len - 1
	for i := 0; i < last; i++ {
		bm[i] = max_u64
	}
	rem := max_active % 64
	if rem == 0 {
		bm[last] = max_u64
	} else {
		bm[last] = (u64(1) << u64(rem)) - u64(1)
	}
}

fn compute_hash_cap(max_active int) !int {
	if max_active <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_active_windows must be positive')
	}
	if u64(max_active) > u64(max_int) / u64(2) {
		return errors.new_literal(err_overflow, .invalid_input, 'window hash index capacity overflow')
	}
	target := u64(max_active) * u64(2)
	mut cap := u64(16)
	for cap < target {
		if cap > u64(max_int) / u64(2) {
			return errors.new_literal(err_overflow, .invalid_input, 'window hash index capacity overflow')
		}
		cap <<= 1
	}
	return int(cap)
}

// WindowEngine aggregates keyed time-windowed streams with bounded active windows,
// explicit clock domains, allowed lateness, and deterministic emission/purge.
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct WindowEngine {
	cfg WindowConfig
mut:
	initialized           bool
	has_wm                bool
	wm_ns                 i64
	next_session_id       u64
	active_count          int
	side_len              int
	free_hint             int
	st_accepted           u64
	st_late_dropped       u64
	st_late_side_output   u64
	st_late_failed        u64
	st_partial_late_panes u64
	st_windows_emitted    u64
	st_late_firings       u64
	st_windows_purged     u64
	windows               []ActiveWindow
	free_bitmap           []u64
	hash_slots            []int
	side_output           []LateEvent
	scratch_spans         []WindowSpan
	scratch_slots         []int
}

fn check_window_engine_alloc_bounds(max_active int, hash_cap int, bm_words int, side_cap int, scratch_cap int) ! {
	if !memory.check_array_metadata_cap(max_active, u64(sizeof(ActiveWindow))) {
		return errors.new_literal(err_overflow, .invalid_input, 'window table allocation size overflow')
	}
	if !memory.check_array_metadata_cap(bm_words, u64(sizeof(u64))) {
		return errors.new_literal(err_overflow, .invalid_input, 'window bitmap allocation size overflow')
	}
	if hash_cap > 0 && !memory.check_array_metadata_cap(hash_cap, u64(sizeof(int))) {
		return errors.new_literal(err_overflow, .invalid_input, 'window hash index allocation size overflow')
	}
	if side_cap > 0 && !memory.check_array_metadata_cap(side_cap, u64(sizeof(LateEvent))) {
		return errors.new_literal(err_overflow, .invalid_input, 'side output allocation size overflow')
	}
	if scratch_cap > 0 {
		if !memory.check_array_metadata_cap(scratch_cap, u64(sizeof(WindowSpan)))
			|| !memory.check_array_metadata_cap(scratch_cap, u64(sizeof(int))) {
			return errors.new_literal(err_overflow, .invalid_input, 'sliding scratch allocation size overflow')
		}
	}
}

// new_window_engine constructs a validated WindowEngine with pre-allocated bounded storage.
pub fn new_window_engine(cfg WindowConfig) !WindowEngine {
	cfg.validate()!
	hash_cap := if cfg.kind != .session { compute_hash_cap(cfg.max_active_windows)! } else { 0 }
	bm_words := bitmap_word_count(cfg.max_active_windows)
	side_cap := if cfg.max_side_output > 0 { cfg.max_side_output } else { 0 }
	scratch_cap := if cfg.kind == .sliding {
		int(1 + (i64(cfg.size) - 1) / i64(cfg.slide))
	} else {
		0
	}
	check_window_engine_alloc_bounds(cfg.max_active_windows, hash_cap, bm_words, side_cap,
		scratch_cap)!
	windows := []ActiveWindow{len: cfg.max_active_windows, cap: cfg.max_active_windows}
	mut free_bitmap := []u64{len: bm_words, cap: bm_words}
	reset_free_bitmap(mut free_bitmap, cfg.max_active_windows)
	mut hash_slots := if hash_cap > 0 {
		[]int{len: hash_cap, cap: hash_cap, init: -1}
	} else {
		[]int{}
	}
	side_output := if side_cap > 0 {
		[]LateEvent{len: side_cap, cap: side_cap}
	} else {
		[]LateEvent{}
	}
	scratch_spans := if scratch_cap > 0 {
		[]WindowSpan{len: scratch_cap, cap: scratch_cap}
	} else {
		[]WindowSpan{}
	}
	scratch_slots := if scratch_cap > 0 {
		[]int{len: scratch_cap, cap: scratch_cap}
	} else {
		[]int{}
	}
	return WindowEngine{
		cfg:             cfg
		initialized:     true
		next_session_id: 1
		windows:         windows
		free_bitmap:     free_bitmap
		hash_slots:      hash_slots
		side_output:     side_output
		scratch_spans:   scratch_spans
		scratch_slots:   scratch_slots
	}
}

fn (e &WindowEngine) is_valid() bool {
	if !e.initialized || e.cfg.max_active_windows <= 0
		|| e.windows.len != e.cfg.max_active_windows {
		return false
	}
	if e.free_bitmap.len != bitmap_word_count(e.cfg.max_active_windows) {
		return false
	}
	if e.cfg.kind != .session && e.hash_slots.len == 0 {
		return false
	}
	if e.cfg.kind == .sliding
		&& (e.scratch_spans.len == 0 || e.scratch_slots.len != e.scratch_spans.len) {
		return false
	}
	return true
}

fn (e &WindowEngine) find_free_slot() int {
	if e.active_count >= e.cfg.max_active_windows || e.free_bitmap.len == 0 {
		return -1
	}
	n_words := e.free_bitmap.len
	mut w := e.free_hint
	if w < 0 || w >= n_words {
		w = 0
	}
	for _ in 0 .. n_words {
		word := e.free_bitmap[w]
		if word != 0 {
			bit := bits.trailing_zeros_64(word)
			idx := int((u64(w) << 6) | u64(bit))
			if idx < e.windows.len {
				return idx
			}
		}
		w++
		if w == n_words {
			w = 0
		}
	}
	return -1
}

fn (mut e WindowEngine) alloc_slot_at(idx int) {
	w := idx >> 6
	bit := u64(idx & 63)
	e.free_bitmap[w] &= ~(u64(1) << bit)
	if e.free_bitmap[w] != 0 {
		if w > e.free_hint {
			e.free_hint = w
		}
	} else if w >= e.free_hint {
		e.free_hint = w + 1
	}
}

fn (mut e WindowEngine) free_slot_at(idx int) {
	w := idx >> 6
	bit := u64(idx & 63)
	e.free_bitmap[w] |= u64(1) << bit
	if w < e.free_hint {
		e.free_hint = w
	}
}

fn (e &WindowEngine) find_window(key u64, sp WindowSpan) int {
	if e.hash_slots.len == 0 {
		return -1
	}
	mask := u64(e.hash_slots.len - 1)
	imask := int(mask)
	mut pos := int(hash_window_key(key, sp) & mask)
	for _ in 0 .. e.hash_slots.len {
		slot := e.hash_slots[pos]
		if slot < 0 {
			return -1
		}
		if e.windows[slot].key == key && e.windows[slot].span.equals(sp) {
			return slot
		}
		pos = (pos + 1) & imask
	}
	return -1
}

fn (mut e WindowEngine) index_insert(slot int) {
	if e.hash_slots.len == 0 {
		return
	}
	mask := u64(e.hash_slots.len - 1)
	imask := int(mask)
	mut pos := int(hash_window_key(e.windows[slot].key, e.windows[slot].span) & mask)
	for _ in 0 .. e.hash_slots.len {
		if e.hash_slots[pos] < 0 {
			e.hash_slots[pos] = slot
			return
		}
		pos = (pos + 1) & imask
	}
}

fn (mut e WindowEngine) index_remove(key u64, sp WindowSpan) {
	if e.hash_slots.len == 0 {
		return
	}
	mask := u64(e.hash_slots.len - 1)
	imask := int(mask)
	mut pos := int(hash_window_key(key, sp) & mask)
	mut found := -1
	for _ in 0 .. e.hash_slots.len {
		slot := e.hash_slots[pos]
		if slot < 0 {
			return
		}
		if e.windows[slot].key == key && e.windows[slot].span.equals(sp) {
			found = pos
			break
		}
		pos = (pos + 1) & imask
	}
	if found < 0 {
		return
	}
	mut hole := found
	mut cur := (hole + 1) & imask
	for _ in 0 .. e.hash_slots.len {
		cand := e.hash_slots[cur]
		if cand < 0 {
			e.hash_slots[hole] = -1
			return
		}
		home := int(hash_window_key(e.windows[cand].key, e.windows[cand].span) & mask)
		dist_hole := (u64(hole) - u64(home)) & mask
		dist_cur := (u64(cur) - u64(home)) & mask
		if dist_hole < dist_cur {
			e.hash_slots[hole] = cand
			hole = cur
		}
		cur = (cur + 1) & imask
	}
	e.hash_slots[hole] = -1
}

// is_fully_late_ns reports whether an event at ts_ns is strictly past the sealed
// watermark horizon across all assigned window spans (pure O(1), 0 allocations).
pub fn (e &WindowEngine) is_fully_late_ns(ts_ns i64) !bool {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'window engine uninitialized')
	}
	if !e.has_wm {
		return false
	}
	lateness := i64(e.cfg.allowed_lateness)
	match e.cfg.kind {
		.tumbling {
			sp := tumbling_span(ts_ns, i64(e.cfg.size), i64(e.cfg.offset))!
			_ = checked_add_i64(sp.end_ns, lateness)!
			return is_window_sealed(sp.end_ns, lateness, e.wm_ns)
		}
		.sliding {
			size_ns := i64(e.cfg.size)
			slide_ns := i64(e.cfg.slide)
			offset_ns := i64(e.cfg.offset)
			mut rem := ts_ns % slide_ns
			if rem < 0 {
				rem += slide_ns
			}
			delta := if rem >= offset_ns { rem - offset_ns } else { rem + (slide_ns - offset_ns) }
			last_start := checked_sub_i64(ts_ns, delta)!
			last_end := checked_add_i64(last_start, size_ns)!
			_ = checked_add_i64(last_end, lateness)!
			return is_window_sealed(last_end, lateness, e.wm_ns)
		}
		.session {
			end_ns := checked_add_i64(ts_ns, i64(e.cfg.session_gap))!
			_ = checked_add_i64(end_ns, lateness)!
			return is_window_sealed(end_ns, lateness, e.wm_ns)
		}
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'unset window kind')
		}
	}
}

fn (mut e WindowEngine) handle_fully_late(key u64, ts_ns i64, value f64) !AcceptStatus {
	match e.cfg.late_policy {
		.drop {
			e.st_late_dropped++
			return .late_dropped
		}
		.side_output {
			if e.side_len >= e.side_output.len {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'side output capacity exceeded')
			}
			e.side_output[e.side_len] = LateEvent{
				key:      key
				event_ns: ts_ns
				value:    value
			}
			e.side_len++
			e.st_late_side_output++
			return .late_side_output
		}
		.fail {
			e.st_late_failed++
			return errors.new_literal(err_late_data, .conflict, 'late event rejected')
		}
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'unset late policy')
		}
	}
}

fn (mut e WindowEngine) accept_tumbling(key u64, ts_ns i64, value f64) !AcceptStatus {
	sp := tumbling_span(ts_ns, i64(e.cfg.size), i64(e.cfg.offset))!
	_ = checked_add_i64(sp.end_ns, i64(e.cfg.allowed_lateness))!
	if e.has_wm && is_window_sealed(sp.end_ns, i64(e.cfg.allowed_lateness), e.wm_ns) {
		return e.handle_fully_late(key, ts_ns, value)
	}
	idx := e.find_window(key, sp)
	if idx >= 0 {
		mut next_stats := e.windows[idx].stats
		next_stats.add(value)!
		e.windows[idx].stats = next_stats
		e.windows[idx].dirty = true
		if e.windows[idx].has_emitted {
			e.windows[idx].is_late_firing = true
		}
		e.st_accepted++
		return .accepted
	}
	free_idx := e.find_free_slot()
	if free_idx < 0 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_active_windows exceeded')
	}
	mut st := new_stats_aggregate(e.cfg.nan_policy)!
	st.add(value)!
	e.windows[free_idx] = ActiveWindow{
		used:  true
		key:   key
		span:  sp
		stats: st
		dirty: true
	}
	e.alloc_slot_at(free_idx)
	e.index_insert(free_idx)
	e.active_count++
	e.st_accepted++
	return .accepted
}

fn (mut e WindowEngine) accept_sliding(key u64, ts_ns i64, value f64) !AcceptStatus {
	n := sliding_spans_into(ts_ns, i64(e.cfg.size), i64(e.cfg.slide), i64(e.cfg.offset), mut
		e.scratch_spans)!
	mut sealed_count := 0
	mut open_count := 0
	mut new_needed := 0
	lateness := i64(e.cfg.allowed_lateness)
	for i := 0; i < n; i++ {
		sp := e.scratch_spans[i]
		_ = checked_add_i64(sp.end_ns, lateness)!
		if e.has_wm && is_window_sealed(sp.end_ns, lateness, e.wm_ns) {
			sealed_count++
			e.scratch_slots[i] = -2
		} else {
			open_count++
			found := e.find_window(key, sp)
			e.scratch_slots[i] = found
			if found < 0 {
				new_needed++
			}
		}
	}
	if open_count == 0 {
		return e.handle_fully_late(key, ts_ns, value)
	}
	if sealed_count > 0 {
		if e.cfg.late_policy == .fail {
			e.st_late_failed++
			return errors.new_literal(err_late_data, .conflict, 'partially late sliding event rejected')
		}
		if e.cfg.late_policy == .side_output && e.side_len >= e.side_output.len {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'side output capacity exceeded')
		}
	}
	if new_needed > e.cfg.max_active_windows - e.active_count {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_active_windows exceeded')
	}
	// Preflight stats update on every existing open pane before mutating any pane.
	for i := 0; i < n; i++ {
		idx := e.scratch_slots[i]
		if idx >= 0 {
			mut probe := e.windows[idx].stats
			probe.add(value)!
		}
	}
	// Commit updates and new panes.
	for i := 0; i < n; i++ {
		idx := e.scratch_slots[i]
		if idx == -2 {
			continue
		}
		if idx >= 0 {
			e.windows[idx].stats.add(value)!
			e.windows[idx].dirty = true
			if e.windows[idx].has_emitted {
				e.windows[idx].is_late_firing = true
			}
		} else {
			free_idx := e.find_free_slot()
			mut st := new_stats_aggregate(e.cfg.nan_policy)!
			st.add(value)!
			e.windows[free_idx] = ActiveWindow{
				used:  true
				key:   key
				span:  e.scratch_spans[i]
				stats: st
				dirty: true
			}
			e.alloc_slot_at(free_idx)
			e.index_insert(free_idx)
			e.active_count++
		}
	}
	if sealed_count > 0 {
		if e.cfg.late_policy == .side_output {
			e.side_output[e.side_len] = LateEvent{
				key:      key
				event_ns: ts_ns
				value:    value
			}
			e.side_len++
			e.st_late_side_output++
		}
		e.st_partial_late_panes += u64(sealed_count)
	}
	e.st_accepted++
	return .accepted
}

fn (mut e WindowEngine) accept_session(key u64, ts_ns i64, value f64) !AcceptStatus {
	gap := i64(e.cfg.session_gap)
	lateness := i64(e.cfg.allowed_lateness)
	end_ns := checked_add_i64(ts_ns, gap)!
	_ = checked_add_i64(end_ns, lateness)!
	prov := WindowSpan{
		start_ns: ts_ns
		end_ns:   end_ns
	}
	if e.has_wm && is_window_sealed(prov.end_ns, lateness, e.wm_ns) {
		return e.handle_fully_late(key, ts_ns, value)
	}
	mut merged_stats := new_stats_aggregate(e.cfg.nan_policy)!
	merged_stats.add(value)!
	mut merged_span := prov
	mut min_sid := u64(0)
	mut any_emitted := false
	mut first_match := -1
	for i := 0; i < e.windows.len; i++ {
		if !e.windows[i].used || e.windows[i].key != key {
			continue
		}
		if e.has_wm && is_window_sealed(e.windows[i].span.end_ns, lateness, e.wm_ns) {
			continue
		}
		if !e.windows[i].span.overlaps(prov) {
			continue
		}
		merged_stats = merged_stats.merge(e.windows[i].stats)!
		if e.windows[i].span.start_ns < merged_span.start_ns {
			merged_span = WindowSpan{
				start_ns: e.windows[i].span.start_ns
				end_ns:   merged_span.end_ns
			}
		}
		if e.windows[i].span.end_ns > merged_span.end_ns {
			merged_span = WindowSpan{
				start_ns: merged_span.start_ns
				end_ns:   e.windows[i].span.end_ns
			}
		}
		if min_sid == 0 || e.windows[i].session_id < min_sid {
			min_sid = e.windows[i].session_id
		}
		if e.windows[i].has_emitted {
			any_emitted = true
		}
		if first_match < 0 {
			first_match = i
		}
	}
	if first_match < 0 {
		free_idx := e.find_free_slot()
		if free_idx < 0 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_active_windows exceeded')
		}
		sid := e.next_session_id
		e.next_session_id++
		e.windows[free_idx] = ActiveWindow{
			used:       true
			key:        key
			session_id: sid
			span:       prov
			stats:      merged_stats
			dirty:      true
		}
		e.alloc_slot_at(free_idx)
		e.active_count++
		e.st_accepted++
		return .accepted
	}
	// Commit merged window into first_match and release all other merged slots.
	for i := first_match + 1; i < e.windows.len; i++ {
		if !e.windows[i].used || e.windows[i].key != key {
			continue
		}
		if e.has_wm && is_window_sealed(e.windows[i].span.end_ns, lateness, e.wm_ns) {
			continue
		}
		if e.windows[i].span.overlaps(prov) {
			e.windows[i] = ActiveWindow{}
			e.free_slot_at(i)
			e.active_count--
		}
	}
	e.windows[first_match] = ActiveWindow{
		used:           true
		key:            key
		session_id:     min_sid
		span:           merged_span
		stats:          merged_stats
		dirty:          true
		has_emitted:    any_emitted
		is_late_firing: any_emitted
	}
	e.st_accepted++
	return .accepted
}

fn (mut e WindowEngine) accept_internal(key u64, ts_ns i64, value f64) !AcceptStatus {
	// Validate sample value against nan_policy before any window lookup or creation.
	mut probe := new_stats_aggregate(e.cfg.nan_policy)!
	probe.add(value)!
	return match e.cfg.kind {
		.tumbling { e.accept_tumbling(key, ts_ns, value) }
		.sliding { e.accept_sliding(key, ts_ns, value) }
		.session { e.accept_session(key, ts_ns, value) }
		.unset { errors.new_literal(err_invalid_config, .invalid_input, 'unset window kind') }
	}
}

// accept ingests an event-time Timestamp sample into WindowEngine.
pub fn (mut e WindowEngine) accept(key u64, ts clock.Timestamp, value f64) !AcceptStatus {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	if e.cfg.clock_domain != .event_time {
		return errors.new_literal(err_clock_domain_mismatch, .invalid_input, 'engine requires processing_time clock')
	}
	ns := timestamp_to_ns(ts)!
	return e.accept_internal(key, ns, value)
}

// accept_ns ingests an event-time nanosecond sample into WindowEngine.
pub fn (mut e WindowEngine) accept_ns(key u64, ts_ns i64, value f64) !AcceptStatus {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	if e.cfg.clock_domain != .event_time {
		return errors.new_literal(err_clock_domain_mismatch, .invalid_input, 'engine requires processing_time clock')
	}
	return e.accept_internal(key, ts_ns, value)
}

// accept_events_atomic ingests a batch of event-time samples atomically.
// On any error, all staged state is freed and e remains completely unchanged.
pub fn (mut e WindowEngine) accept_events_atomic(events []WindowEvent) !WindowBatchAcceptReport {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	if e.cfg.clock_domain != .event_time {
		return errors.new_literal(err_clock_domain_mismatch, .invalid_input, 'engine requires processing_time clock')
	}
	if events.len == 0 {
		return WindowBatchAcceptReport{}
	}
	mut staged := WindowEngine{
		cfg:                   e.cfg
		initialized:           true
		has_wm:                e.has_wm
		wm_ns:                 e.wm_ns
		next_session_id:       e.next_session_id
		active_count:          e.active_count
		side_len:              e.side_len
		free_hint:             e.free_hint
		st_accepted:           e.st_accepted
		st_late_dropped:       e.st_late_dropped
		st_late_side_output:   e.st_late_side_output
		st_late_failed:        e.st_late_failed
		st_partial_late_panes: e.st_partial_late_panes
		st_windows_emitted:    e.st_windows_emitted
		st_late_firings:       e.st_late_firings
		st_windows_purged:     e.st_windows_purged
		windows:               []ActiveWindow{len: e.windows.len, cap: e.windows.len}
		free_bitmap:           []u64{len: e.free_bitmap.len, cap: e.free_bitmap.len}
		hash_slots:            if e.hash_slots.len > 0 {
			[]int{len: e.hash_slots.len, cap: e.hash_slots.len}
		} else {
			[]int{}
		}
		side_output:           if e.side_output.len > 0 {
			[]LateEvent{len: e.side_output.len, cap: e.side_output.len}
		} else {
			[]LateEvent{}
		}
		scratch_spans:         if e.scratch_spans.len > 0 {
			[]WindowSpan{len: e.scratch_spans.len, cap: e.scratch_spans.len}
		} else {
			[]WindowSpan{}
		}
		scratch_slots:         if e.scratch_slots.len > 0 {
			[]int{len: e.scratch_slots.len, cap: e.scratch_slots.len}
		} else {
			[]int{}
		}
	}
	mut committed := false
	defer {
		if !committed {
			staged.destroy()
		}
	}
	for i := 0; i < e.windows.len; i++ {
		staged.windows[i] = e.windows[i]
	}
	for i := 0; i < e.free_bitmap.len; i++ {
		staged.free_bitmap[i] = e.free_bitmap[i]
	}
	for i := 0; i < e.hash_slots.len; i++ {
		staged.hash_slots[i] = e.hash_slots[i]
	}
	for i := 0; i < e.side_len; i++ {
		staged.side_output[i] = e.side_output[i]
	}
	mut accepted := u64(0)
	mut late_dropped := u64(0)
	mut late_side_output := u64(0)
	mut side_output_added := u64(0)
	for ev in events {
		side_before := staged.st_late_side_output
		st := staged.accept_ns(ev.key, ev.event_ns, ev.value)!
		side_delta := staged.st_late_side_output - side_before
		side_output_added += side_delta
		match st {
			.accepted { accepted++ }
			.late_dropped { late_dropped++ }
			.late_side_output { late_side_output++ }
			.unset {}
		}
	}
	e.free_buffers()
	e = staged
	committed = true
	return WindowBatchAcceptReport{
		accepted:          accepted
		late_dropped:      late_dropped
		late_side_output:  late_side_output
		side_output_added: side_output_added
	}
}

fn read_manual_clock_ns(clk &clock.ManualClock) !i64 {
	ts := clk.now() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid manual clock')
	}
	return timestamp_to_ns(ts)
}

fn read_system_clock_ns(clk clock.SystemClock) !i64 {
	ts := clk.now() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid system clock')
	}
	return timestamp_to_ns(ts)
}

// accept_at_clock ingests a processing-time sample stamped by clk.
pub fn (mut e WindowEngine) accept_at_clock(key u64, clk &clock.ManualClock, value f64) !AcceptStatus {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	if e.cfg.clock_domain != .processing_time {
		return errors.new_literal(err_clock_domain_mismatch, .invalid_input, 'engine requires event_time')
	}
	ns := read_manual_clock_ns(clk)!
	return e.accept_internal(key, ns, value)
}

// accept_at_system_clock ingests a processing-time sample stamped by clk.
pub fn (mut e WindowEngine) accept_at_system_clock(key u64, clk clock.SystemClock, value f64) !AcceptStatus {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	if e.cfg.clock_domain != .processing_time {
		return errors.new_literal(err_clock_domain_mismatch, .invalid_input, 'engine requires event_time')
	}
	ns := read_system_clock_ns(clk)!
	return e.accept_internal(key, ns, value)
}

// advance_watermark advances the watermark using a validated clock.Timestamp.
pub fn (mut e WindowEngine) advance_watermark(wm clock.Timestamp) !WindowBatch {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	ns := timestamp_to_ns(wm)!
	return e.advance_watermark_ns(ns)
}

// advance_watermark_ns advances the watermark, emitting ready dirty windows and purging sealed ones.
// Allocates WindowBatch before committing state mutations (prepare-before-commit).
pub fn (mut e WindowEngine) advance_watermark_ns(wm_ns i64) !WindowBatch {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	if e.has_wm && wm_ns < e.wm_ns {
		return errors.new_literal(err_watermark_regression, .conflict, 'window engine watermark regressed')
	}
	mut emit_count := 0
	for i := 0; i < e.windows.len; i++ {
		if e.windows[i].used && e.windows[i].dirty && wm_ns >= e.windows[i].span.end_ns {
			emit_count++
		}
	}
	mut results := if emit_count > 0 {
		[]WindowResult{len: emit_count, cap: emit_count}
	} else {
		[]WindowResult{}
	}
	mut out_idx := 0
	for i := 0; i < e.windows.len; i++ {
		if e.windows[i].used && e.windows[i].dirty && wm_ns >= e.windows[i].span.end_ns {
			results[out_idx] = WindowResult{
				key:            e.windows[i].key
				session_id:     e.windows[i].session_id
				span:           e.windows[i].span
				stats:          e.windows[i].stats
				is_late_firing: e.windows[i].is_late_firing
			}
			out_idx++
		}
	}
	sort_results_in_place(mut results)
	// Commit state mutations and purges after batch allocation succeeds.
	e.wm_ns = wm_ns
	e.has_wm = true
	lateness := i64(e.cfg.allowed_lateness)
	for i := 0; i < e.windows.len; i++ {
		if !e.windows[i].used {
			continue
		}
		if e.windows[i].dirty && wm_ns >= e.windows[i].span.end_ns {
			e.windows[i].dirty = false
			e.windows[i].has_emitted = true
			e.st_windows_emitted++
			if e.windows[i].is_late_firing {
				e.st_late_firings++
				e.windows[i].is_late_firing = false
			}
		}
		if is_window_sealed(e.windows[i].span.end_ns, lateness, wm_ns) {
			if e.cfg.kind != .session {
				e.index_remove(e.windows[i].key, e.windows[i].span)
			}
			e.windows[i] = ActiveWindow{}
			e.free_slot_at(i)
			e.active_count--
			e.st_windows_purged++
		}
	}
	return WindowBatch{
		initialized: true
		results:     results
	}
}

// flush_all emits all dirty active windows in deterministic order and purges all active windows.
pub fn (mut e WindowEngine) flush_all() !WindowBatch {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	mut emit_count := 0
	for i := 0; i < e.windows.len; i++ {
		if e.windows[i].used && e.windows[i].dirty {
			emit_count++
		}
	}
	mut results := if emit_count > 0 {
		[]WindowResult{len: emit_count, cap: emit_count}
	} else {
		[]WindowResult{}
	}
	mut out_idx := 0
	for i := 0; i < e.windows.len; i++ {
		if e.windows[i].used && e.windows[i].dirty {
			results[out_idx] = WindowResult{
				key:            e.windows[i].key
				session_id:     e.windows[i].session_id
				span:           e.windows[i].span
				stats:          e.windows[i].stats
				is_late_firing: e.windows[i].is_late_firing
			}
			out_idx++
		}
	}
	sort_results_in_place(mut results)
	mut purged_any := false
	for i := 0; i < e.windows.len; i++ {
		if !e.windows[i].used {
			continue
		}
		purged_any = true
		if e.windows[i].dirty {
			e.st_windows_emitted++
			if e.windows[i].is_late_firing {
				e.st_late_firings++
			}
		}
		e.windows[i] = ActiveWindow{}
		e.active_count--
		e.st_windows_purged++
	}
	if purged_any {
		for i := 0; i < e.hash_slots.len; i++ {
			e.hash_slots[i] = -1
		}
		reset_free_bitmap(mut e.free_bitmap, e.cfg.max_active_windows)
		e.free_hint = 0
	}
	return WindowBatch{
		initialized: true
		results:     results
	}
}

// drain_side_output drains all buffered LateEvents into a caller-owned LateEventBatch.
pub fn (mut e WindowEngine) drain_side_output() !LateEventBatch {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized window engine')
	}
	n := e.side_len
	mut events := if n > 0 {
		[]LateEvent{len: n, cap: n}
	} else {
		[]LateEvent{}
	}
	for i := 0; i < n; i++ {
		events[i] = e.side_output[i]
		e.side_output[i] = LateEvent{}
	}
	e.side_len = 0
	return LateEventBatch{
		initialized: true
		events:      events
	}
}

// watermark returns the current watermark frontier in nanoseconds, or none if unset.
pub fn (e &WindowEngine) watermark() ?i64 {
	if !e.is_valid() || !e.has_wm {
		return none
	}
	return e.wm_ns
}

// active_window_count returns the number of currently active windows.
pub fn (e &WindowEngine) active_window_count() int {
	if !e.is_valid() {
		return 0
	}
	return e.active_count
}

// side_output_count returns the number of buffered side-output late events.
pub fn (e &WindowEngine) side_output_count() int {
	if !e.is_valid() {
		return 0
	}
	return e.side_len
}

// stats returns a snapshot of diagnostic WindowStats counters.
pub fn (e &WindowEngine) stats() WindowStats {
	if !e.is_valid() {
		return WindowStats{}
	}
	return WindowStats{
		accepted:           e.st_accepted
		late_dropped:       e.st_late_dropped
		late_side_output:   e.st_late_side_output
		late_failed:        e.st_late_failed
		partial_late_panes: e.st_partial_late_panes
		windows_emitted:    e.st_windows_emitted
		late_firings:       e.st_late_firings
		windows_purged:     e.st_windows_purged
	}
}

fn (mut e WindowEngine) free_buffers() {
	if e.windows.cap > 0 {
		unsafe { e.windows.free() }
	}
	if e.free_bitmap.cap > 0 {
		unsafe { e.free_bitmap.free() }
	}
	if e.hash_slots.cap > 0 {
		unsafe { e.hash_slots.free() }
	}
	if e.side_output.cap > 0 {
		unsafe { e.side_output.free() }
	}
	if e.scratch_spans.cap > 0 {
		unsafe { e.scratch_spans.free() }
	}
	if e.scratch_slots.cap > 0 {
		unsafe { e.scratch_slots.free() }
	}
}

// destroy releases all owned WindowEngine buffers idempotently under -gc none.
pub fn (mut e WindowEngine) destroy() {
	e.free_buffers()
	e = WindowEngine{}
}
