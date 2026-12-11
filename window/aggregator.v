module window

import base.errors
import kernels
import kernels.numeric
import kernels.stats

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
