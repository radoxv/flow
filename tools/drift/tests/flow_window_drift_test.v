module main

import base.clock
import base.errors
import drift_v
import flow.window
import math
import time
import x.json2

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
