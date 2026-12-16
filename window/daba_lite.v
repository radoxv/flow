module window

import base.errors
import memory

// DabaLiteConfig configures a bounded worst-case O(1) DABA Lite Sliding Window
// Aggregator (DabaLite[T]).
pub struct DabaLiteConfig {
pub:
	capacity int
}

// validate verifies that DabaLiteConfig has a positive capacity.
pub fn (c DabaLiteConfig) validate() ! {
	if c.capacity <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'daba_lite capacity must be positive')
	}
}

// DabaLite is a bounded de-amortized Two-Stack Sliding Window Aggregator
// providing worst-case O(1) push (<= 2 combines), pop (<= 1 combine), and
// query (<= 2 combines) for any total associative semigroup/monoid operator
// CombineFn[T] (including non-invertible and non-commutative operators).
// Backed by two preallocated memory.Buffer[T] rings (vals, aggs; 0 allocations
// post-init, 33% less storage than Swag[T]). T and all values returned by
// combine must be trivially-copyable, heap-free value types (clear() and
// destroy() release only raw backing storage under -gc none).
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct DabaLite[T] {
mut:
	vals        memory.Buffer[T]
	aggs        memory.Buffer[T]
	cap_val     int
	head_idx    int
	tail_idx    int
	c_idx       int
	len_f       int
	len_b_flip  int
	len_b       int
	flip_rem    int
	flip_first  bool
	flipping    bool
	b_flip_agg  T
	back_agg    T
	combine     CombineFn[T] = unsafe { nil }
	initialized bool
}

// new_daba_lite constructs a bounded DabaLite[T] with explicit capacity and
// non-nil combine function.
pub fn new_daba_lite[T](cfg DabaLiteConfig, combine CombineFn[T]) !DabaLite[T] {
	cfg.validate()!
	if combine == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'daba_lite combine function must not be nil')
	}
	mut vals := memory.buffer[T](cfg.capacity) or { return map_memory_err(err) }
	mut aggs := memory.Buffer[T]{}
	mut ok := false
	defer {
		if !ok {
			vals.destroy()
			aggs.destroy()
		}
	}
	aggs = memory.buffer[T](cfg.capacity) or { return map_memory_err(err) }
	ok = true
	return DabaLite[T]{
		vals:        vals
		aggs:        aggs
		cap_val:     cfg.capacity
		combine:     combine
		initialized: true
	}
}

// is_valid reports whether d owns initialized backing storage, consistent state,
// and a non-nil combine function.
pub fn (d &DabaLite[T]) is_valid() bool {
	if !d.initialized || d.cap_val <= 0 || d.combine == unsafe { nil } {
		return false
	}
	if d.len_f < 0 || d.len_b_flip < 0 || d.len_b < 0 {
		return false
	}
	if d.len_f > d.cap_val || d.len_b_flip > d.cap_val - d.len_f
		|| d.len_b > d.cap_val - d.len_f - d.len_b_flip {
		return false
	}
	if d.head_idx < 0 || d.head_idx >= d.cap_val || d.tail_idx < 0 || d.tail_idx >= d.cap_val
		|| d.c_idx < 0 || d.c_idx >= d.cap_val {
		return false
	}
	total_len := d.len_f + d.len_b_flip + d.len_b
	expected_tail := int((u64(d.head_idx) + u64(total_len)) % u64(d.cap_val))
	if d.tail_idx != expected_tail {
		return false
	}
	if d.flipping {
		if d.len_f <= 0 || d.len_b_flip <= 0 || d.flip_rem <= 0
			|| d.flip_rem > d.len_f + d.len_b_flip {
			return false
		}
		if d.flip_rem != 2 * d.len_f - d.len_b {
			return false
		}
		expected_c := int((u64(d.head_idx) + u64(d.flip_rem)) % u64(d.cap_val))
		if d.c_idx != expected_c {
			return false
		}
	} else {
		if d.len_b_flip != 0 || d.flip_rem != 0 {
			return false
		}
		if (total_len > 0 && d.len_f <= 0) || d.len_b > d.len_f {
			return false
		}
	}
	return d.vals.is_valid() && d.aggs.is_valid()
}

// len returns the number of active elements in d (0 if uninitialized).
pub fn (d &DabaLite[T]) len() int {
	if !d.is_valid() {
		return 0
	}
	return d.len_f + d.len_b_flip + d.len_b
}

// cap returns the fixed capacity of d (0 if uninitialized).
pub fn (d &DabaLite[T]) cap() int {
	if !d.is_valid() {
		return 0
	}
	return d.cap_val
}

// is_empty reports whether d has zero elements (or is uninitialized).
pub fn (d &DabaLite[T]) is_empty() bool {
	return !d.is_valid() || (d.len_f == 0 && d.len_b_flip == 0 && d.len_b == 0)
}

// is_full reports whether d is valid and at its fixed capacity.
pub fn (d &DabaLite[T]) is_full() bool {
	return d.is_valid() && d.len_f + d.len_b_flip + d.len_b >= d.cap_val
}

fn (mut d DabaLite[T]) start_flip() {
	d.flipping = true
	d.len_b_flip = d.len_b
	d.len_b = 0
	d.b_flip_agg = d.back_agg
	d.back_agg = T{}
	d.flip_rem = d.len_f + d.len_b_flip
	d.flip_first = true
	d.c_idx = d.tail_idx
}

fn (mut d DabaLite[T]) flip_step() ! {
	if d.flip_rem == 0 {
		d.len_f += d.len_b_flip
		d.len_b_flip = 0
		d.flipping = false
		d.flip_first = false
		d.b_flip_agg = T{}
		return
	}
	prev_c := d.c_idx
	next_c := if d.c_idx == 0 { d.cap_val - 1 } else { d.c_idx - 1 }
	v := d.vals.at(next_c) or { return map_memory_err(err) }
	if d.flip_first {
		d.aggs.set(next_c, v) or { return map_memory_err(err) }
		d.flip_first = false
	} else {
		right_agg := d.aggs.at(prev_c) or { return map_memory_err(err) }
		d.aggs.set(next_c, d.combine(v, right_agg)) or { return map_memory_err(err) }
	}
	d.c_idx = next_c
	d.flip_rem--
	if d.flip_rem == 0 {
		d.len_f += d.len_b_flip
		d.len_b_flip = 0
		d.flipping = false
		d.flip_first = false
		d.b_flip_agg = T{}
	}
}

// push appends item as the newest element in worst-case O(1) time (<= 2 combines),
// failing closed with err_limit_exceeded when d is full (leaving state unchanged).
pub fn (mut d DabaLite[T]) push(item T) ! {
	if !d.initialized || d.combine == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized daba_lite')
	}
	if d.len_f + d.len_b_flip + d.len_b >= d.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'daba_lite capacity exceeded')
	}
	d.vals.set(d.tail_idx, item) or { return map_memory_err(err) }
	next_tail := d.tail_idx + 1
	d.tail_idx = if next_tail == d.cap_val { 0 } else { next_tail }
	d.back_agg = if d.len_b == 0 { item } else { d.combine(d.back_agg, item) }
	d.len_b++
	if d.flipping {
		d.flip_step()!
	} else if d.len_b > d.len_f {
		d.start_flip()
		d.flip_step()!
	}
}

// pop removes and returns the oldest element in worst-case O(1) time (<= 1 combine),
// failing closed with err_empty_window when d is empty.
pub fn (mut d DabaLite[T]) pop() !T {
	if !d.initialized || d.combine == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized daba_lite')
	}
	if d.len_f == 0 && d.len_b_flip == 0 && d.len_b == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty daba_lite')
	}
	val := d.vals.at(d.head_idx) or { return map_memory_err(err) }
	next_head := d.head_idx + 1
	d.head_idx = if next_head == d.cap_val { 0 } else { next_head }
	d.len_f--
	if d.flipping {
		d.flip_rem--
		d.flip_step()!
	} else if d.len_b > d.len_f {
		d.start_flip()
		d.flip_step()!
	}
	return val
}

// query returns the aggregate over all active elements in exact oldest-to-newest
// order in worst-case O(1) time (<= 2 combines) without mutating d.
// Fails closed with err_empty_window when d is empty.
pub fn (d &DabaLite[T]) query() !T {
	if !d.initialized || d.combine == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized daba_lite')
	}
	if d.len_f == 0 && d.len_b_flip == 0 && d.len_b == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty daba_lite')
	}
	front_agg := d.aggs.at(d.head_idx) or { return map_memory_err(err) }
	if d.flipping {
		left := d.combine(front_agg, d.b_flip_agg)
		if d.len_b == 0 {
			return left
		}
		return d.combine(left, d.back_agg)
	}
	if d.len_b == 0 {
		return front_agg
	}
	return d.combine(front_agg, d.back_agg)
}

// clear resets d to empty in O(1) while retaining allocated capacity.
pub fn (mut d DabaLite[T]) clear() {
	if !d.is_valid() {
		return
	}
	d.head_idx = 0
	d.tail_idx = 0
	d.c_idx = 0
	d.len_f = 0
	d.len_b_flip = 0
	d.len_b = 0
	d.flip_rem = 0
	d.flip_first = false
	d.flipping = false
	d.b_flip_agg = T{}
	d.back_agg = T{}
}

// destroy releases all owned backing buffers idempotently under -gc none.
pub fn (mut d DabaLite[T]) destroy() {
	if d.initialized {
		d.vals.destroy()
		d.aggs.destroy()
	}
	d.cap_val = 0
	d.head_idx = 0
	d.tail_idx = 0
	d.c_idx = 0
	d.len_f = 0
	d.len_b_flip = 0
	d.len_b = 0
	d.flip_rem = 0
	d.flip_first = false
	d.flipping = false
	d.b_flip_agg = T{}
	d.back_agg = T{}
	d.combine = unsafe { nil }
	d.initialized = false
}
