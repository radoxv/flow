module window

import base.errors
import kernels
import kernels.numeric
import kernels.stats
import memory

fn map_stats_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		stats.err_invalid_policy {
			errors.new_literal(err_invalid_config, .invalid_input, 'unset nan policy')
		}
		stats.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
		}
		stats.err_nan_or_inf, stats.err_invalid_ddof {
			errors.new_literal(err_invalid_input, .invalid_input, 'invalid input or ddof')
		}
		stats.err_empty_input {
			errors.new_literal(err_empty_window, .invalid_input, 'empty window aggregate')
		}
		stats.err_policy_mismatch {
			errors.new_literal(err_policy_mismatch, .conflict, 'nan policy mismatch')
		}
		stats.err_overflow {
			errors.new_literal(err_overflow, .invalid_input, 'aggregate overflow')
		}
		else {
			errors.new_literal(err_invalid_input, .invalid_input, 'stats aggregate error')
		}
	}
}

fn map_numeric_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		numeric.err_invalid_policy {
			errors.new_literal(err_invalid_config, .invalid_input, 'unset nan policy')
		}
		numeric.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
		}
		numeric.err_nan_or_inf {
			errors.new_literal(err_invalid_input, .invalid_input, 'non-finite input under reject policy')
		}
		numeric.err_policy_mismatch {
			errors.new_literal(err_policy_mismatch, .conflict, 'nan policy mismatch')
		}
		numeric.err_overflow {
			errors.new_literal(err_overflow, .invalid_input, 'aggregate overflow')
		}
		else {
			errors.new_literal(err_invalid_input, .invalid_input, 'numeric accumulator error')
		}
	}
}

// StatsAggregate is a zero-heap value wrapper combining kernels.stats.Moments
// and kernels.numeric.Accumulator (Neumaier compensated sum).
pub struct StatsAggregate {
	initialized bool
mut:
	moments stats.Moments
	acc     numeric.Accumulator
}

// new_stats_aggregate constructs an empty StatsAggregate with explicit NanPolicy.
pub fn new_stats_aggregate(nan_policy kernels.NanPolicy) !StatsAggregate {
	if nan_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'unset nan policy')
	}
	m := stats.new_moments(nan_policy) or { return map_stats_err(err) }
	a := numeric.new_accumulator(nan_policy) or { return map_numeric_err(err) }
	return StatsAggregate{
		moments:     m
		acc:         a
		initialized: true
	}
}

// is_valid reports whether a was constructed via new_stats_aggregate or merge.
pub fn (a StatsAggregate) is_valid() bool {
	return a.initialized && a.moments.is_valid() && a.acc.is_valid()
}

// policy returns the configured kernels.NanPolicy.
pub fn (a StatsAggregate) policy() kernels.NanPolicy {
	if !a.is_valid() {
		return .unset
	}
	return a.moments.policy()
}

// count returns the number of samples folded into a.
pub fn (a StatsAggregate) count() u64 {
	if !a.is_valid() {
		return 0
	}
	return a.moments.count()
}

// add folds x into a atomically (staging both Moments and Accumulator before committing).
pub fn (mut a StatsAggregate) add(x f64) ! {
	if !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	mut next_m := a.moments
	next_m.add(x) or { return map_stats_err(err) }
	mut next_a := a.acc
	next_a.add(x) or { return map_numeric_err(err) }
	a.moments = next_m
	a.acc = next_a
}

// merge combines a and other into a new StatsAggregate without mutating either input.
pub fn (a StatsAggregate) merge(other StatsAggregate) !StatsAggregate {
	if !a.is_valid() || !other.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	next_m := a.moments.merge(other.moments) or { return map_stats_err(err) }
	next_a := a.acc.merge(other.acc) or { return map_numeric_err(err) }
	return StatsAggregate{
		moments:     next_m
		acc:         next_a
		initialized: true
	}
}

// sum returns the compensated sum (0.0 on an empty valid StatsAggregate).
pub fn (a StatsAggregate) sum() !f64 {
	if !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	if a.moments.count() == 0 {
		return 0.0
	}
	return a.acc.sum() or { return map_numeric_err(err) }
}

// mean returns the sample mean (err_empty_window when count == 0).
pub fn (a StatsAggregate) mean() !f64 {
	if !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	return a.moments.mean() or { return map_stats_err(err) }
}

// min returns the minimum observed value (err_empty_window when count == 0).
pub fn (a StatsAggregate) min() !f64 {
	if !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	return a.moments.min() or { return map_stats_err(err) }
}

// max returns the maximum observed value (err_empty_window when count == 0).
pub fn (a StatsAggregate) max() !f64 {
	if !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	return a.moments.max() or { return map_stats_err(err) }
}

// variance returns the variance with explicit ddof >= 0 (requires count > ddof).
pub fn (a StatsAggregate) variance(ddof int) !f64 {
	if !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	if a.moments.count() == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'aggregate has no samples')
	}
	return a.moments.variance(ddof) or { return map_stats_err(err) }
}

// std_dev returns sqrt(variance(ddof)).
pub fn (a StatsAggregate) std_dev(ddof int) !f64 {
	if !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stats aggregate')
	}
	if a.moments.count() == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'aggregate has no samples')
	}
	return a.moments.std_dev(ddof) or { return map_stats_err(err) }
}

// IntAggregate is a zero-heap checked i64 monoid (count, sum, min, max).
pub struct IntAggregate {
mut:
	n       u64
	sum_val i64
	min_val i64
	max_val i64
}

// new_int_aggregate returns an empty IntAggregate identity element.
pub fn new_int_aggregate() IntAggregate {
	return IntAggregate{}
}

// count returns the number of folded integer samples.
pub fn (a IntAggregate) count() u64 {
	return a.n
}

// sum returns the checked i64 sum (0 on empty aggregate).
pub fn (a IntAggregate) sum() i64 {
	return a.sum_val
}

// min returns the minimum sample (err_empty_window when count == 0).
pub fn (a IntAggregate) min() !i64 {
	if a.n == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty int aggregate')
	}
	return a.min_val
}

// max returns the maximum sample (err_empty_window when count == 0).
pub fn (a IntAggregate) max() !i64 {
	if a.n == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty int aggregate')
	}
	return a.max_val
}

// add folds x into a atomically, failing with err_overflow on i64 or u64 overflow.
pub fn (mut a IntAggregate) add(x i64) ! {
	if a.n == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'int aggregate count overflow')
	}
	new_sum := checked_add_i64(a.sum_val, x)!
	if a.n == 0 {
		a.n = 1
		a.sum_val = new_sum
		a.min_val = x
		a.max_val = x
		return
	}
	a.n++
	a.sum_val = new_sum
	if x < a.min_val {
		a.min_val = x
	}
	if x > a.max_val {
		a.max_val = x
	}
}

// merge combines a and other into a new IntAggregate without mutating either input.
pub fn (a IntAggregate) merge(other IntAggregate) !IntAggregate {
	if a.n == 0 {
		return other
	}
	if other.n == 0 {
		return a
	}
	if a.n > max_u64 - other.n {
		return errors.new_literal(err_overflow, .invalid_input, 'int aggregate count overflow')
	}
	new_sum := checked_add_i64(a.sum_val, other.sum_val)!
	return IntAggregate{
		n:       a.n + other.n
		sum_val: new_sum
		min_val: if other.min_val < a.min_val { other.min_val } else { a.min_val }
		max_val: if other.max_val > a.max_val { other.max_val } else { a.max_val }
	}
}

fn map_memory_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		memory.err_invalid_size {
			errors.new_literal(err_invalid_config, .invalid_input, 'invalid swag capacity')
		}
		memory.err_overflow {
			errors.new_literal(err_overflow, .invalid_input, 'swag capacity overflow')
		}
		memory.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized swag')
		}
		memory.err_limit_exceeded {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'swag limit exceeded')
		}
		memory.err_allocation_failed {
			errors.new_literal(err_limit_exceeded, .unavailable, 'swag buffer allocation failed')
		}
		else {
			errors.new_literal(err_invalid_input, .invalid_input, 'swag buffer error')
		}
	}
}

// CombineFn is a total associative binary operator (left ⊗ right) for Swag[T].
// Exact sliding-window equivalence requires associativity:
//   combine(combine(a, b), c) == combine(a, combine(b, c)).
// Commutativity and invertibility are not required; Swag[T] preserves exact
// oldest-to-newest (left-to-right) operand order.
// T and all values returned by combine must be trivially-copyable, heap-free
// value types: Swag[T] releases only raw backing storage on clear()/destroy()
// and does not invoke element destructors under -gc none.
// Floating-point addition in IEEE-754 is not strictly associative; use exact
// associative monoids/semigroups (e.g., min/max, gcd, modular rings) when
// bit-exact equivalence with a linear fold is required.
pub type CombineFn[T] = fn (T, T) T

// SwagConfig configures a bounded Two-Stack Sliding Window Aggregator (Swag[T]).
pub struct SwagConfig {
pub:
	capacity int
}

// validate verifies that SwagConfig has a positive capacity.
pub fn (c SwagConfig) validate() ! {
	if c.capacity <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'swag capacity must be positive')
	}
}

// Swag is a bounded Two-Stack Sliding Window Aggregator providing O(1) amortized
// push/pop and O(1) worst-case query for any total associative semigroup/monoid
// operator (including non-invertible and non-commutative operators).
// Backed by preallocated memory.Buffer[T] storage (0 allocations post-init);
// T must be a trivially-copyable, heap-free value type (no element destructors
// are invoked on overwrite, transfer, clear(), or destroy() under -gc none).
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct Swag[T] {
mut:
	front_vals  memory.Buffer[T]
	front_aggs  memory.Buffer[T]
	back_vals   memory.Buffer[T]
	back_agg    T
	front_len   int
	back_len    int
	cap_val     int
	combine     CombineFn[T] = unsafe { nil }
	initialized bool
}

// new_swag constructs a bounded Swag[T] with explicit capacity and non-nil combine function.
pub fn new_swag[T](cfg SwagConfig, combine CombineFn[T]) !Swag[T] {
	cfg.validate()!
	if combine == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'swag combine function must not be nil')
	}
	mut front_vals := memory.buffer[T](cfg.capacity) or { return map_memory_err(err) }
	mut front_aggs := memory.Buffer[T]{}
	mut back_vals := memory.Buffer[T]{}
	mut ok := false
	defer {
		if !ok {
			front_vals.destroy()
			front_aggs.destroy()
			back_vals.destroy()
		}
	}
	front_aggs = memory.buffer[T](cfg.capacity) or { return map_memory_err(err) }
	back_vals = memory.buffer[T](cfg.capacity) or { return map_memory_err(err) }
	ok = true
	return Swag[T]{
		front_vals:  front_vals
		front_aggs:  front_aggs
		back_vals:   back_vals
		cap_val:     cfg.capacity
		combine:     combine
		initialized: true
	}
}

// is_valid reports whether s owns initialized backing storage, consistent lengths, and a non-nil combine function.
pub fn (s &Swag[T]) is_valid() bool {
	return s.initialized && s.cap_val > 0 && s.front_len >= 0 && s.back_len >= 0
		&& s.front_len <= s.cap_val - s.back_len && s.combine != unsafe { nil }
		&& s.front_vals.is_valid() && s.front_aggs.is_valid() && s.back_vals.is_valid()
}

// len returns the number of active elements in s (0 if uninitialized).
pub fn (s &Swag[T]) len() int {
	if !s.is_valid() {
		return 0
	}
	return s.front_len + s.back_len
}

// cap returns the fixed capacity of s (0 if uninitialized).
pub fn (s &Swag[T]) cap() int {
	if !s.is_valid() {
		return 0
	}
	return s.cap_val
}

// is_empty reports whether s has zero elements (or is uninitialized).
pub fn (s &Swag[T]) is_empty() bool {
	return !s.is_valid() || (s.front_len == 0 && s.back_len == 0)
}

// is_full reports whether s is valid and at its fixed capacity.
pub fn (s &Swag[T]) is_full() bool {
	return s.is_valid() && s.front_len + s.back_len >= s.cap_val
}

// push appends item as the newest element in O(1), failing closed with
// err_limit_exceeded when s is full (leaving state unchanged).
pub fn (mut s Swag[T]) push(item T) ! {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized swag')
	}
	if s.front_len + s.back_len >= s.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'swag capacity exceeded')
	}
	next_agg := if s.back_len == 0 { item } else { s.combine(s.back_agg, item) }
	s.back_vals.set(s.back_len, item) or { return map_memory_err(err) }
	s.back_agg = next_agg
	s.back_len++
}

// pop removes and returns the oldest element in O(1) amortized time, failing
// closed with err_empty_window when s is empty.
pub fn (mut s Swag[T]) pop() !T {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized swag')
	}
	if s.front_len == 0 && s.back_len == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty swag')
	}
	if s.front_len > 0 {
		idx := s.front_len - 1
		val := s.front_vals.at(idx) or { return map_memory_err(err) }
		s.front_len = idx
		return val
	}
	// Front stack is empty: transfer back[back_len-1 .. 1] into front[0 .. back_len-2]
	// preserving exact oldest-to-newest (left-to-right) combine order, and return back[0].
	oldest := s.back_vals.at(0) or { return map_memory_err(err) }
	rem := s.back_len - 1
	if rem > 0 {
		last := s.back_vals.at(rem) or { return map_memory_err(err) }
		s.front_vals.set(0, last) or { return map_memory_err(err) }
		s.front_aggs.set(0, last) or { return map_memory_err(err) }
		mut acc := last
		for j := 1; j < rem; j++ {
			v := s.back_vals.at(rem - j) or { return map_memory_err(err) }
			acc = s.combine(v, acc)
			s.front_vals.set(j, v) or { return map_memory_err(err) }
			s.front_aggs.set(j, acc) or { return map_memory_err(err) }
		}
	}
	s.front_len = rem
	s.back_len = 0
	s.back_agg = T{}
	return oldest
}

// query returns the aggregate over all active elements in exact oldest-to-newest
// order (front_agg ⊗ back_agg) in O(1) worst-case time without mutating s.
// Fails closed with err_empty_window when s is empty.
pub fn (s &Swag[T]) query() !T {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized swag')
	}
	if s.front_len == 0 && s.back_len == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty swag')
	}
	if s.front_len == 0 {
		return s.back_agg
	}
	front_agg := s.front_aggs.at(s.front_len - 1) or { return map_memory_err(err) }
	if s.back_len == 0 {
		return front_agg
	}
	return s.combine(front_agg, s.back_agg)
}

// clear resets s to empty in O(1) while retaining allocated capacity.
pub fn (mut s Swag[T]) clear() {
	if !s.is_valid() {
		return
	}
	s.front_len = 0
	s.back_len = 0
	s.back_agg = T{}
}

// destroy releases all owned backing buffers idempotently under -gc none.
pub fn (mut s Swag[T]) destroy() {
	if s.initialized {
		s.front_vals.destroy()
		s.front_aggs.destroy()
		s.back_vals.destroy()
	}
	s.back_agg = T{}
	s.front_len = 0
	s.back_len = 0
	s.cap_val = 0
	s.combine = unsafe { nil }
	s.initialized = false
}
