module main

import base.clock
import base.errors
import drift_v
import flow.window
import math
import time
import x.json2

const drift_swag_mod = u64(1_000_000_007)

struct DriftMat2 {
	a00 u64
	a01 u64
	a10 u64
	a11 u64
}

fn drift_mat2_mul(l DriftMat2, r DriftMat2) DriftMat2 {
	return DriftMat2{
		a00: (l.a00 * r.a00 + l.a01 * r.a10) % drift_swag_mod
		a01: (l.a00 * r.a01 + l.a01 * r.a11) % drift_swag_mod
		a10: (l.a10 * r.a00 + l.a11 * r.a10) % drift_swag_mod
		a11: (l.a10 * r.a01 + l.a11 * r.a11) % drift_swag_mod
	}
}

fn drift_min_i64(a i64, b i64) i64 {
	return if a <= b { a } else { b }
}

fn drift_max_i64(a i64, b i64) i64 {
	return if a >= b { a } else { b }
}

struct DriftCountedMin {
	val     i64
	counter &u64 = unsafe { nil }
}

fn drift_counted_min(l DriftCountedMin, r DriftCountedMin) DriftCountedMin {
	if l.counter != unsafe { nil } {
		unsafe {
			*l.counter = *l.counter + 1
		}
	}
	return if l.val <= r.val { l } else { r }
}

fn w_when_i64_list(ctx &drift_v.DriftContext, case_id string, key string) ![]i64 {
	raw := ctx.when_any(case_id, key)!
	arr := raw.as_array()
	mut out := []i64{cap: arr.len}
	for item in arr {
		out << item.i64()
	}
	return out
}

fn run_window_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_tert := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	match op {
		'tumbling_euclidean' {
			size_ns := ctx.when_int(case_id, 'int_input')!
			samples := w_when_i64_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			items_out = []json2.Any{cap: samples.len}
			mut all_ok := true
			for ts in samples {
				sp := window.tumbling_span(ts, size_ns, 0)!
				if sp.end_ns - sp.start_ns != size_ns || !sp.contains(ts) {
					all_ok = false
				}
				items_out << json2.Any(sp.start_ns)
			}
			bool_out = all_ok
		}
		'sliding_coverage' {
			size_ns := ctx.when_int(case_id, 'int_input')!
			slide_ns := ctx.when_int(case_id, 'int_arg')!
			ts_ns := ctx.when_int(case_id, 'int_extra')!
			mut dst := []window.WindowSpan{len: 16, cap: 16}
			defer {
				unsafe { dst.free() }
			}
			cnt := window.sliding_spans_into(ts_ns, size_ns, slide_ns, 0, mut dst)!
			int_out = i64(cnt)
			items_out = []json2.Any{cap: cnt}
			for i := 0; i < cnt; i++ {
				items_out << json2.Any(dst[i].start_ns)
			}
			// Non-divisor check: size=3, slide=2, offset=0, ts=1 -> 1 span [0, 3)
			cnt_nd := window.sliding_spans_into(1, 3, 2, 0, mut dst)!
			bool_out = cnt_nd == 1 && dst[0].start_ns == 0 && dst[0].end_ns == 3
		}
		'watermark_multi_source' {
			disorder := ctx.when_int(case_id, 'int_arg')!
			mut wt := window.new_watermark_tracker(window.WatermarkConfig{
				source_count:         2
				max_out_of_orderness: time.Duration(disorder)
				order_policy:         .clamp_monotonic
			})!
			defer {
				wt.destroy()
			}
			_ = wt.observe_ns(0, 1000)!
			if _ := wt.current() {
				bool_out = false
			} else {
				bool_out = true
			}
			r1 := wt.observe_ns(1, 800)!
			int_out = r1.watermark_ns
			r2 := wt.observe_ns(1, 600)!
			int_sec = r2.watermark_ns
			r3 := wt.set_source_idle(1, true)!
			int_tert = r3.watermark_ns
			r4 := wt.set_source_idle(1, false)!
			sr1 := wt.source_reading(1)!
			bool_sec = r4.valid && r4.watermark_ns == 900 && sr1.valid && sr1.watermark_ns == 700
		}
		'watermark_strict_regress' {
			t0 := ctx.when_int(case_id, 'int_input')!
			t1 := ctx.when_int(case_id, 'int_arg')!
			disorder := ctx.when_int(case_id, 'int_extra')!
			mut wt := window.new_watermark_tracker(window.WatermarkConfig{
				source_count:         1
				max_out_of_orderness: time.Duration(disorder)
				order_policy:         .reject_regression
			})!
			defer {
				wt.destroy()
			}
			_ = wt.observe_ns(0, t0)!
			if _ := wt.observe_ns(0, t1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = wt.current() or { -1 }
		}
		'tumbling_emit_purge' {
			size_s := ctx.when_int(case_id, 'int_input')!
			mut eng := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .event_time
				late_policy:        .drop
				nan_policy:         .reject
				size:               time.Duration(size_s) * time.second
				allowed_lateness:   0
				max_active_windows: 8
			})!
			defer {
				eng.destroy()
			}
			_ = eng.accept_ns(1, 2 * i64(time.second), 10.0)!
			_ = eng.accept_ns(1, 8 * i64(time.second), 20.0)!
			_ = eng.accept_ns(1, 12 * i64(time.second), 30.0)!
			mut batch := eng.advance_watermark_ns(10 * i64(time.second))!
			defer {
				batch.destroy()
			}
			if batch.len() == 1 {
				res := batch.at(0)!
				text_out = '${res.span.start_ns}:${res.span.end_ns}'
				int_out = i64(res.stats.count())
				m := res.stats.mean()!
				int_sec = i64(m)
			}
			int_tert = i64(eng.active_window_count())
		}
		'session_bridge_merge' {
			gap_s := ctx.when_int(case_id, 'int_input')!
			mut eng := window.new_window_engine(window.WindowConfig{
				kind:               .session
				clock_domain:       .event_time
				late_policy:        .drop
				nan_policy:         .reject
				session_gap:        time.Duration(gap_s) * time.second
				max_active_windows: 8
			})!
			defer {
				eng.destroy()
			}
			_ = eng.accept_ns(1, 0, 10.0)!
			_ = eng.accept_ns(1, 7 * i64(time.second), 30.0)!
			int_out = i64(eng.active_window_count())
			_ = eng.accept_ns(1, 4 * i64(time.second), 20.0)!
			int_sec = i64(eng.active_window_count())
			mut batch := eng.advance_watermark_ns(12 * i64(time.second))!
			defer {
				batch.destroy()
			}
			if batch.len() == 1 {
				res := batch.at(0)!
				text_out = '${res.span.start_ns}:${res.span.end_ns}'
				int_tert = i64(res.stats.count())
				m := res.stats.mean()!
				bool_out = math.abs(m - 20.0) < 1e-12
			}
		}
		'late_policy_all_three' {
			size_s := ctx.when_int(case_id, 'int_input')!
			// .drop
			mut e_drop := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .event_time
				late_policy:        .drop
				nan_policy:         .reject
				size:               time.Duration(size_s) * time.second
				max_active_windows: 4
			})!
			defer {
				e_drop.destroy()
			}
			mut bd := e_drop.advance_watermark_ns(10 * i64(time.second))!
			bd.destroy()
			st_d := e_drop.accept_ns(1, 3 * i64(time.second), 1.0)!
			if st_d == .late_dropped {
				int_out = i64(e_drop.stats().late_dropped)
			}

			// .side_output
			mut e_side := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .event_time
				late_policy:        .side_output
				nan_policy:         .reject
				size:               time.Duration(size_s) * time.second
				max_active_windows: 4
				max_side_output:    4
			})!
			defer {
				e_side.destroy()
			}
			mut bs := e_side.advance_watermark_ns(10 * i64(time.second))!
			bs.destroy()
			st_s := e_side.accept_ns(1, 3 * i64(time.second), 2.0)!
			mut sb := e_side.drain_side_output()!
			defer {
				sb.destroy()
			}
			int_sec = i64(sb.len())
			bool_out = st_s == .late_side_output && sb.len() == 1

			// .fail
			mut e_fail := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .event_time
				late_policy:        .fail
				nan_policy:         .reject
				size:               time.Duration(size_s) * time.second
				max_active_windows: 4
			})!
			defer {
				e_fail.destroy()
			}
			mut bf := e_fail.advance_watermark_ns(10 * i64(time.second))!
			bf.destroy()
			if _ := e_fail.accept_ns(1, 3 * i64(time.second), 3.0) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'allowed_lateness_firing' {
			size_s := ctx.when_int(case_id, 'int_input')!
			lat_s := ctx.when_int(case_id, 'int_arg')!
			mut eng := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .event_time
				late_policy:        .drop
				nan_policy:         .reject
				size:               time.Duration(size_s) * time.second
				allowed_lateness:   time.Duration(lat_s) * time.second
				max_active_windows: 4
			})!
			defer {
				eng.destroy()
			}
			_ = eng.accept_ns(1, 2 * i64(time.second), 10.0)!
			mut b1 := eng.advance_watermark_ns(10 * i64(time.second))!
			defer {
				b1.destroy()
			}
			r1 := b1.at(0)!
			bool_out = b1.len() == 1 && !r1.is_late_firing

			_ = eng.accept_ns(1, 4 * i64(time.second), 30.0)!
			mut b2 := eng.advance_watermark_ns(12 * i64(time.second))!
			defer {
				b2.destroy()
			}
			r2 := b2.at(0)!
			if r2.is_late_firing {
				int_out = i64(r2.stats.count())
				m2 := r2.stats.mean()!
				int_sec = i64(m2)
			}

			mut b3 := eng.advance_watermark_ns(15 * i64(time.second))!
			defer {
				b3.destroy()
			}
			bool_sec = b3.len() == 0
			int_tert = i64(eng.active_window_count())
		}
		'processing_time_manual_clock' {
			size_s := ctx.when_int(case_id, 'int_input')!
			t0 := clock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mclk := clock.new_manual_clock(t0, 0)!
			defer {
				mclk.destroy()
			}
			mut eng := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .processing_time
				late_policy:        .drop
				nan_policy:         .reject
				size:               time.Duration(size_s) * time.second
				max_active_windows: 4
			})!
			defer {
				eng.destroy()
			}
			if _ := eng.accept_ns(1, 0, 1.0) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			_ = eng.accept_at_clock(1, &mclk, 10.0)!
			mclk.advance(5 * time.second)!
			_ = eng.accept_at_clock(1, &mclk, 20.0)!
			mut b := eng.advance_watermark_ns(10 * i64(time.second))!
			defer {
				b.destroy()
			}
			if b.len() == 1 {
				res := b.at(0)!
				text_out = '${res.span.start_ns}:${res.span.end_ns}'
				int_sec = i64(res.stats.count())
			}
		}
		'window_unset_zero' {
			if mut z := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .event_time
				late_policy:        .unset
				nan_policy:         .reject
				size:               10 * time.second
				max_active_windows: 4
			})
			{
				z.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			if mut z2 := window.new_window_engine(window.WindowConfig{
				kind:               .sliding
				clock_domain:       .event_time
				late_policy:        .drop
				nan_policy:         .reject
				size:               5 * time.second
				slide:              10 * time.second
				max_active_windows: 4
			})
			{
				z2.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut zeng := window.WindowEngine{}
			if mut zb := zeng.flush_all() {
				zb.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'window_index_evict_reuse' {
			cap := int(ctx.when_int(case_id, 'int_input')!)
			size_s := ctx.when_int(case_id, 'int_arg')!
			mut eng := window.new_window_engine(window.WindowConfig{
				kind:               .tumbling
				clock_domain:       .event_time
				late_policy:        .fail
				nan_policy:         .reject
				size:               time.Duration(size_s) * time.second
				allowed_lateness:   0
				max_active_windows: cap
			})!
			defer {
				eng.destroy()
			}
			_ = eng.accept_ns(1, 2 * i64(time.second), 10.0)!
			_ = eng.accept_ns(2, 3 * i64(time.second), 20.0)!
			_ = eng.accept_ns(3, 12 * i64(time.second), 30.0)!
			_ = eng.accept_ns(4, 13 * i64(time.second), 40.0)!
			mut b1 := eng.advance_watermark_ns(10 * i64(time.second))!
			int_out = i64(b1.len())
			b1.destroy()
			// Update surviving key 3 and reuse the 2 freed slots with keys 5 and 6.
			_ = eng.accept_ns(3, 15 * i64(time.second), 50.0)!
			_ = eng.accept_ns(5, 22 * i64(time.second), 60.0)!
			_ = eng.accept_ns(6, 23 * i64(time.second), 70.0)!
			int_sec = i64(eng.active_window_count())
			// Atomic batch rollback on late event preserves index, slots, and late_failed == 0.
			bad_batch := [
				window.WindowEvent{
					key:      3
					event_ns: 16 * i64(time.second)
					value:    99.0
				},
				window.WindowEvent{
					key:      1
					event_ns: 3 * i64(time.second)
					value:    1.0
				},
			]
			defer {
				unsafe { bad_batch.free() }
			}
			mut batch_rolled_back := false
			if _ := eng.accept_events_atomic(bad_batch) {
			} else {
				batch_rolled_back = errors.code_of(err) == window.err_late_data
				errors.destroy_error(err)
			}
			bool_out = batch_rolled_back && eng.active_window_count() == cap
				&& eng.stats().late_failed == 0
			// Capacity saturation fails closed with 50107.
			if _ := eng.accept_ns(7, 25 * i64(time.second), 1.0) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			mut bf := eng.flush_all()!
			defer {
				bf.destroy()
			}
			int_tert = i64(bf.len())
			if bf.len() == 4 {
				r0 := bf.at(0)!
				r1 := bf.at(1)!
				r2 := bf.at(2)!
				r3 := bf.at(3)!
				r0_sum := r0.stats.sum()!
				bool_sec = r0.key == 3 && r0.stats.count() == 2 && math.abs(r0_sum - 80.0) < 1e-9
					&& r1.key == 4 && r2.key == 5 && r3.key == 6 && eng.active_window_count() == 0
			}
		}
		'watermark_tree_extremes' {
			n_src := int(ctx.when_int(case_id, 'int_input')!)
			mut wt := window.new_watermark_tracker(window.WatermarkConfig{
				source_count:         n_src
				max_out_of_orderness: 0
				order_policy:         .clamp_monotonic
			})!
			defer {
				wt.destroy()
			}
			_ = wt.observe_ns(0, min_i64)!
			_ = wt.observe_ns(1, 0)!
			_ = wt.observe_ns(2, max_i64)!
			_ = wt.observe_ns(3, max_i64)!
			r_min := wt.observe_ns(4, max_i64)!
			r_zero := wt.set_source_idle(0, true)!
			bool_out = r_min.valid && r_min.watermark_ns == min_i64 && r_zero.valid
			int_out = r_zero.watermark_ns
			r_max := wt.set_source_idle(1, true)!
			_ = wt.set_source_idle(2, true)!
			_ = wt.set_source_idle(3, true)!
			r_all_idle := wt.set_source_idle(4, true)!
			r_react := wt.set_source_idle(0, false)!
			sr0 := wt.source_reading(0)!
			bool_sec = r_max.valid && r_max.watermark_ns == max_i64 && r_all_idle.valid
				&& r_all_idle.watermark_ns == max_i64 && r_react.valid
				&& r_react.watermark_ns == max_i64 && sr0.valid && sr0.watermark_ns == min_i64
			int_sec = i64(wt.source_count())
			text_out = '${r_min.watermark_ns}:${r_max.watermark_ns}'
		}
		'swag_noncommutative_fifo' {
			cap := int(ctx.when_int(case_id, 'int_limit')!)
			mut sm := window.new_swag[DriftMat2](window.SwagConfig{ capacity: cap }, drift_mat2_mul)!
			defer {
				sm.destroy()
			}
			m_a := DriftMat2{
				a00: 1
				a01: 2
				a10: 0
				a11: 1
			}
			m_b := DriftMat2{
				a00: 1
				a01: 0
				a10: 3
				a11: 1
			}
			m_c := DriftMat2{
				a00: 2
				a01: 1
				a10: 1
				a11: 3
			}
			m_d := DriftMat2{
				a00: 4
				a01: 5
				a10: 2
				a11: 1
			}
			sm.push(m_a)!
			sm.push(m_b)!
			sm.push(m_c)!
			popped := sm.pop()!
			sm.push(m_d)!
			q := sm.query()!
			exp := drift_mat2_mul(drift_mat2_mul(m_b, m_c), m_d)
			rev := drift_mat2_mul(m_d, drift_mat2_mul(m_b, m_c))
			bool_out = popped == m_a && q == exp && exp != rev
			int_out = i64(q.a00)
			items_out = []json2.Any{cap: 4}
			items_out << json2.Any(i64(q.a00))
			items_out << json2.Any(i64(q.a01))
			items_out << json2.Any(i64(q.a10))
			items_out << json2.Any(i64(q.a11))

			mut smin := window.new_swag[i64](window.SwagConfig{ capacity: cap }, drift_min_i64)!
			defer {
				smin.destroy()
			}
			mut smax := window.new_swag[i64](window.SwagConfig{ capacity: cap }, drift_max_i64)!
			defer {
				smax.destroy()
			}
			smin.push(5)!
			smin.push(20)!
			smin.push(10)!
			_ = smin.pop()!
			smin.push(15)!
			int_sec = smin.query()!

			smax.push(5)!
			smax.push(20)!
			smax.push(10)!
			_ = smax.pop()!
			smax.push(15)!
			int_tert = smax.query()!
			smin.clear()
			smax.clear()
			bool_sec = smin.is_empty() && smax.is_empty() && smin.cap() == cap
		}
		'swag_fail_closed_bounds' {
			cap := int(ctx.when_int(case_id, 'int_limit')!)
			if mut s0 := window.new_swag[i64](window.SwagConfig{ capacity: 0 }, drift_min_i64) {
				s0.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut z := window.Swag[i64]{}
			if _ := z.push(1) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut s := window.new_swag[i64](window.SwagConfig{ capacity: cap }, drift_min_i64)!
			defer {
				s.destroy()
			}
			mut empty_pop_ok := false
			if _ := s.query() {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if _ := s.pop() {
			} else {
				empty_pop_ok = errors.code_of(err) == window.err_empty_window
				errors.destroy_error(err)
			}
			bool_out = empty_pop_ok
			s.push(10)!
			s.push(20)!
			if _ := s.push(30) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			len_ok := s.len() == cap && (s.query() or { -1 }) == 10
			p0 := s.pop()!
			p1 := s.pop()!
			bool_sec = len_ok && p0 == 10 && p1 == 20 && s.is_empty()
		}
		'daba_lite_noncommutative_fifo' {
			cap := int(ctx.when_int(case_id, 'int_limit')!)
			mut dm := window.new_daba_lite[DriftMat2](window.DabaLiteConfig{ capacity: cap },
				drift_mat2_mul)!
			defer {
				dm.destroy()
			}
			m_a := DriftMat2{
				a00: 1
				a01: 2
				a10: 0
				a11: 1
			}
			m_b := DriftMat2{
				a00: 1
				a01: 0
				a10: 3
				a11: 1
			}
			m_c := DriftMat2{
				a00: 2
				a01: 1
				a10: 1
				a11: 3
			}
			m_d := DriftMat2{
				a00: 4
				a01: 5
				a10: 2
				a11: 1
			}
			dm.push(m_a)!
			dm.push(m_b)!
			dm.push(m_c)!
			popped := dm.pop()!
			dm.push(m_d)!
			q := dm.query()!
			exp := drift_mat2_mul(drift_mat2_mul(m_b, m_c), m_d)
			rev := drift_mat2_mul(m_d, drift_mat2_mul(m_b, m_c))
			bool_out = popped == m_a && q == exp && exp != rev
			int_out = i64(q.a00)
			items_out = []json2.Any{cap: 4}
			items_out << json2.Any(i64(q.a00))
			items_out << json2.Any(i64(q.a01))
			items_out << json2.Any(i64(q.a10))
			items_out << json2.Any(i64(q.a11))

			// Verify worst-case O(1) single-op combine bounds across W = 64
			mut calls := u64(0)
			mut dc := window.new_daba_lite[DriftCountedMin](window.DabaLiteConfig{ capacity: 64 },
				drift_counted_min)!
			defer {
				dc.destroy()
			}
			mut max_pop := u64(0)
			mut max_push := u64(0)
			mut max_q := u64(0)
			for i := 0; i < 64; i++ {
				dc.push(DriftCountedMin{ val: i64(100 - i), counter: &calls })!
			}
			for i := 0; i < 160; i++ {
				c0 := calls
				_ = dc.pop()!
				c1 := calls
				if c1 - c0 > max_pop {
					max_pop = c1 - c0
				}
				dc.push(DriftCountedMin{ val: i64(i * 3 % 97), counter: &calls })!
				c2 := calls
				if c2 - c1 > max_push {
					max_push = c2 - c1
				}
				_ = dc.query()!
				c3 := calls
				if c3 - c2 > max_q {
					max_q = c3 - c2
				}
			}
			int_sec = i64(max_pop)
			int_tert = i64(max_push)
			dc.clear()
			bool_sec = max_pop <= 1 && max_push <= 2 && max_q <= 2 && dc.is_empty()
		}
		'daba_lite_fail_closed_bounds' {
			cap := int(ctx.when_int(case_id, 'int_limit')!)
			if mut d0 := window.new_daba_lite[i64](window.DabaLiteConfig{ capacity: 0 },
				drift_min_i64)
			{
				d0.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut z := window.DabaLite[i64]{}
			if _ := z.push(1) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut d := window.new_daba_lite[i64](window.DabaLiteConfig{ capacity: cap }, drift_min_i64)!
			defer {
				d.destroy()
			}
			mut empty_pop_ok := false
			if _ := d.query() {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if _ := d.pop() {
			} else {
				empty_pop_ok = errors.code_of(err) == window.err_empty_window
				errors.destroy_error(err)
			}
			bool_out = empty_pop_ok
			d.push(10)!
			d.push(20)!
			if _ := d.push(30) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			q_val := d.query()!
			len_ok := d.len() == cap && q_val == 10
			p0 := d.pop()!
			p1 := d.pop()!
			bool_sec = len_ok && p0 == 10 && p1 == 20 && d.is_empty()
		}
		'fiba_ooo_noncommutative' {
			cap := int(ctx.when_int(case_id, 'int_limit')!)
			mut fb := window.new_fiba[DriftMat2](window.FibaConfig{ capacity: cap }, drift_mat2_mul)!
			defer {
				fb.destroy()
			}
			m_a := DriftMat2{
				a00: 1
				a01: 2
				a10: 0
				a11: 1
			}
			m_b := DriftMat2{
				a00: 1
				a01: 0
				a10: 3
				a11: 1
			}
			m_c := DriftMat2{
				a00: 2
				a01: 1
				a10: 1
				a11: 3
			}
			m_d := DriftMat2{
				a00: 4
				a01: 5
				a10: 2
				a11: 1
			}
			// Out-of-order inserts with duplicate ts=200: sorted order is (100,A),(200,B),(200,D),(300,C)
			fb.insert(300, m_c)!
			fb.insert(100, m_a)!
			fb.insert(200, m_b)!
			fb.insert(200, m_d)!
			q_all := fb.query()!
			exp_all := drift_mat2_mul(drift_mat2_mul(drift_mat2_mul(m_a, m_b), m_d), m_c)
			qr := fb.query_range(200, 300)!
			exp_bd := drift_mat2_mul(m_b, m_d)
			rev_db := drift_mat2_mul(m_d, m_b)
			items_out = []json2.Any{cap: 4}
			items_out << json2.Any(i64(qr.a00))
			items_out << json2.Any(i64(qr.a01))
			items_out << json2.Any(i64(qr.a10))
			items_out << json2.Any(i64(qr.a11))

			ev_dup := fb.evict_timestamp(200)!
			ev_cnt := fb.evict_before(200)!
			int_out = i64(ev_cnt)
			int_sec = i64(fb.len())
			oldest := fb.peek_oldest()!
			int_tert = oldest.ts_ns
			q_rem := fb.query()!
			bool_out = q_all == exp_all && qr == exp_bd && exp_bd != rev_db && ev_dup.value == m_b
			bool_sec = q_rem == drift_mat2_mul(m_d, m_c) && oldest.value == m_d
		}
		'fiba_fail_closed_bounds' {
			cap := int(ctx.when_int(case_id, 'int_limit')!)
			if mut f0 := window.new_fiba[i64](window.FibaConfig{ capacity: 0 }, drift_min_i64) {
				f0.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut z := window.Fiba[i64]{}
			if _ := z.insert(1, 1) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut fb := window.new_fiba[i64](window.FibaConfig{ capacity: cap }, drift_min_i64)!
			defer {
				fb.destroy()
			}
			if _ := fb.query() {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			fb.insert(20, 10)!
			fb.insert(10, 20)!
			mut bad_range_ok := false
			if _ := fb.query_range(20, 20) {
			} else {
				bad_range_ok = errors.code_of(err) == window.err_invalid_input
				errors.destroy_error(err)
			}
			mut miss_ev_ok := false
			if _ := fb.evict_timestamp(999) {
			} else {
				miss_ev_ok = errors.code_of(err) == window.err_invalid_input
				errors.destroy_error(err)
			}
			bool_out = bad_range_ok && miss_ev_ok
			if _ := fb.insert(30, 5) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			p0 := fb.pop_oldest()!
			p1 := fb.pop_oldest()!
			bool_sec = p0.ts_ns == 10 && p0.value == 20 && p1.ts_ns == 20 && p1.value == 10
				&& fb.is_empty()
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_tert)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['text_output'] = json2.Any(text_out)
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			obs_map.free()
			if items_out.cap > 0 {
				items_out.free()
			}
			obs.free()
			if err_code != '' {
				err_code.free()
			}
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_flow_window_contract() ! {
	cases := [
		'tumbling-span-positive-and-negative-euclidean',
		'sliding-spans-coverage-count-and-bounds',
		'watermark-multi-source-min-and-monotonic',
		'watermark-strict-regression-rejected',
		'tumbling-window-emit-and-purge-on-watermark',
		'session-window-merges-bridging-out-of-order-events',
		'late-policy-drop-and-side-output-and-fail',
		'allowed-lateness-late-firing-and-purge',
		'processing-time-manual-clock-deterministic',
		'window-unset-policy-and-zero-value-rejected',
		'window-index-eviction-reuse-and-batch-atomic',
		'watermark-tree-extreme-bounds-and-idle-churn',
		'swag-noncommutative-fifo-and-transfer',
		'swag-bounds-empty-full-and-uninit-rejected',
		'daba-lite-noncommutative-fifo-and-worst-case-bounds',
		'daba-lite-bounds-empty-full-and-uninit-rejected',
		'fiba-out-of-order-noncommutative-eviction-and-range',
		'fiba-bounds-empty-full-missing-and-uninit-rejected',
	]
	defer {
		unsafe { cases.free() }
	}
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'flow-window'
		test:     'tools.drift.tests.flow_window_drift_test#test_flow_window_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_window_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
