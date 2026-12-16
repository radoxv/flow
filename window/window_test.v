module window

import base.clock
import base.errors
import math
import time

fn assert_err_code(err IError, expected_code int) {
	code := errors.code_of(err)
	errors.destroy_error(err)
	assert code == expected_code
}

fn test_window_span_and_timestamps() {
	sp_bad := WindowSpan{
		start_ns: 10
		end_ns:   10
	}
	assert !sp_bad.is_valid()
	assert !sp_bad.contains(10)
	if _ := sp_bad.duration_ns() {
		assert false
	} else {
		assert_err_code(err, err_invalid_input)
	}

	sp := WindowSpan{
		start_ns: -100
		end_ns:   200
	}
	assert sp.is_valid()
	assert sp.contains(-100)
	assert sp.contains(199)
	assert !sp.contains(200)
	assert (sp.duration_ns() or { -1 }) == 300
	assert sp.equals(WindowSpan{ start_ns: -100, end_ns: 200 })
	assert sp.overlaps(WindowSpan{ start_ns: 199, end_ns: 250 })
	assert !sp.overlaps(WindowSpan{ start_ns: 200, end_ns: 250 })

	// Overflow duration_ns
	sp_big := WindowSpan{
		start_ns: min_i64
		end_ns:   10
	}
	if _ := sp_big.duration_ns() {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}

	// Zero / unset Timestamp rejected
	if _ := timestamp_to_ns(clock.Timestamp{}) {
		assert false
	} else {
		assert_err_code(err, err_invalid_timestamp)
	}
	if _ := ns_to_timestamp(0, .unset) {
		assert false
	} else {
		assert_err_code(err, err_invalid_timestamp)
	}

	// Exact min_i64 and max_i64 round-trip
	ts_min := ns_to_timestamp(min_i64, .manual) or {
		assert false
		return
	}
	assert ts_min.unix_seconds() == -9223372037
	assert ts_min.nanoseconds() == 145224192
	assert (timestamp_to_ns(ts_min) or { 0 }) == min_i64

	ts_neg1 := ns_to_timestamp(-1, .manual) or {
		assert false
		return
	}
	assert ts_neg1.unix_seconds() == -1
	assert ts_neg1.nanoseconds() == 999_999_999
	assert (timestamp_to_ns(ts_neg1) or { 0 }) == -1

	ts_max := ns_to_timestamp(max_i64, .manual) or {
		assert false
		return
	}
	assert (timestamp_to_ns(ts_max) or { 0 }) == max_i64

	// Out of i64 range
	ts_under := clock.new_timestamp(-9223372037, 145224191, 0, .utc_z, 9, .manual) or {
		assert false
		return
	}
	if _ := timestamp_to_ns(ts_under) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	ts_over := clock.new_timestamp(9223372036, 854775808, 0, .utc_z, 9, .manual) or {
		assert false
		return
	}
	if _ := timestamp_to_ns(ts_over) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
}

fn test_tumbling_and_sliding_geometry() {
	// Negative and positive tumbling spans
	s1 := tumbling_span(-1, 1000, 0) or {
		assert false
		return
	}
	assert s1.start_ns == -1000 && s1.end_ns == 0
	s2 := tumbling_span(-1000, 1000, 0) or {
		assert false
		return
	}
	assert s2.start_ns == -1000 && s2.end_ns == 0
	s3 := tumbling_span(-1001, 1000, 0) or {
		assert false
		return
	}
	assert s3.start_ns == -2000 && s3.end_ns == -1000

	// Offset tumbling
	so := tumbling_span(250, 1000, 300) or {
		assert false
		return
	}
	assert so.start_ns == -700 && so.end_ns == 300

	// Boundary overflow on min_i64 / max_i64
	if _ := tumbling_span(min_i64, 1000, 0) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	if _ := tumbling_span(max_i64, 1000, 0) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}

	// Non-divisor sliding: size=3, slide=2, offset=0, ts=1 -> [0, 3)
	mut dst := []WindowSpan{len: 4, cap: 4}
	defer {
		unsafe { dst.free() }
	}
	n1 := sliding_spans_into(1, 3, 2, 0, mut dst) or {
		assert false
		return
	}
	assert n1 == 1
	assert dst[0].start_ns == 0 && dst[0].end_ns == 3

	// size=1000, slide=250, offset=0, ts=500 -> [-250, 750), [0, 1000), [250, 1250), [500, 1500)
	n2 := sliding_spans_into(500, 1000, 250, 0, mut dst) or {
		assert false
		return
	}
	assert n2 == 4
	assert dst[0].start_ns == -250 && dst[1].start_ns == 0 && dst[2].start_ns == 250
		&& dst[3].start_ns == 500

	// Too small dst fails atomically
	mut small := []WindowSpan{len: 2, cap: 2}
	defer {
		unsafe { small.free() }
	}
	small[0] = WindowSpan{
		start_ns: 77
		end_ns:   88
	}
	if _ := sliding_spans_into(500, 1000, 250, 0, mut small) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert small[0].start_ns == 77

	// Overflow on min_i64 + 1 fails atomically without touching dst
	dst[0] = WindowSpan{
		start_ns: 123
		end_ns:   456
	}
	if _ := sliding_spans_into(min_i64 + 1, 1000, 250, 0, mut dst) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	assert dst[0].start_ns == 123 && dst[0].end_ns == 456
}

fn test_watermark_tracker_policies_and_idleness() {
	// Zero-value & invalid config
	mut zw := WatermarkTracker{}
	zw.destroy()
	if _ := zw.observe_ns(0, 100) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if mut bad := new_watermark_tracker(WatermarkConfig{
		source_count:         1
		max_out_of_orderness: 0
		order_policy:         .unset
	})
	{
		bad.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}

	// Strict regression rejection even when disorder > 0
	mut strict := new_watermark_tracker(WatermarkConfig{
		source_count:         1
		max_out_of_orderness: 100 * time.nanosecond
		order_policy:         .reject_regression
	}) or {
		assert false
		return
	}
	defer {
		strict.destroy()
	}
	r0 := strict.observe_ns(0, 1000) or {
		assert false
		return
	}
	assert r0.valid && r0.watermark_ns == 900
	if _ := strict.observe_ns(0, 950) {
		assert false
	} else {
		assert_err_code(err, err_watermark_regression)
	}
	assert (strict.current() or { -1 }) == 900

	// Equal timestamp observe_ns accepted under strict mode without rejecting
	r_eq := strict.observe_ns(0, 1000) or {
		assert false
		return
	}
	assert r_eq.valid && r_eq.watermark_ns == 900

	// advance_source_ns under strict mode: rejects regression, leaves source_reading unchanged
	if _ := strict.advance_source_ns(0, 899) {
		assert false
	} else {
		assert_err_code(err, err_watermark_regression)
	}
	sr_strict := strict.source_reading(0) or {
		assert false
		return
	}
	assert sr_strict.valid && sr_strict.watermark_ns == 900
	r_adv := strict.advance_source_ns(0, 1100) or {
		assert false
		return
	}
	assert r_adv.valid && r_adv.watermark_ns == 1100

	// Multi-source idle & reactivate
	mut ms := new_watermark_tracker(WatermarkConfig{
		source_count:         2
		max_out_of_orderness: 100 * time.nanosecond
		order_policy:         .clamp_monotonic
	}) or {
		assert false
		return
	}
	defer {
		ms.destroy()
	}
	r_first := ms.observe_ns(0, 1000) or {
		assert false
		return
	}
	assert !r_first.valid
	if _ := ms.current() {
		assert false
	}

	r_second := ms.observe_ns(1, 800) or {
		assert false
		return
	}
	assert r_second.valid && r_second.watermark_ns == 700

	// Idle source 1 -> global advances to source 0 (900)
	r_idle := ms.set_source_idle(1, true) or {
		assert false
		return
	}
	assert r_idle.valid && r_idle.watermark_ns == 900

	// Reactivate source 1 -> global holds 900, source 1 reading still 700
	r_react := ms.set_source_idle(1, false) or {
		assert false
		return
	}
	assert r_react.valid && r_react.watermark_ns == 900
	sr1 := ms.source_reading(1) or {
		assert false
		return
	}
	assert sr1.valid && sr1.watermark_ns == 700

	// All idle -> holds 900
	_ = ms.set_source_idle(0, true) or {
		assert false
		return
	}
	r_all_idle := ms.set_source_idle(1, true) or {
		assert false
		return
	}
	assert r_all_idle.valid && r_all_idle.watermark_ns == 900
}

fn test_aggregators_precision_and_atomicity() {
	// Uninitialized StatsAggregate
	mut zs := StatsAggregate{}
	if _ := zs.add(1.0) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := zs.mean() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}

	// Empty StatsAggregate: sum() == 0.0, mean() -> err_empty_window
	mut sa := new_stats_aggregate(.reject) or {
		assert false
		return
	}
	assert (sa.sum() or { -1.0 }) == 0.0
	if _ := sa.mean() {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}
	if _ := sa.variance(0) {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}
	if _ := sa.std_dev(0) {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}

	// Compensated sum [1e16, 1.0, -1e16] == 1.0
	sa.add(1e16) or {
		assert false
		return
	}
	sa.add(1.0) or {
		assert false
		return
	}
	sa.add(-1e16) or {
		assert false
		return
	}
	assert math.abs((sa.sum() or { 0.0 }) - 1.0) < 1e-12

	// NaN rejected atomically
	if _ := sa.add(math.nan()) {
		assert false
	} else {
		assert_err_code(err, err_invalid_input)
	}
	assert sa.count() == 3

	// Policy mismatch on merge
	sb := new_stats_aggregate(.propagate) or {
		assert false
		return
	}
	if _ := sa.merge(sb) {
		assert false
	} else {
		assert_err_code(err, err_policy_mismatch)
	}

	// IntAggregate overflow atomicity & empty errors
	mut ia := new_int_aggregate()
	if _ := ia.min() {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}
	if _ := ia.max() {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}
	ia.add(max_i64) or {
		assert false
		return
	}
	if _ := ia.add(1) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	assert ia.count() == 1 && ia.sum() == max_i64
}

fn test_window_engine_mixed_sliding_and_sessions_and_clock() {
	// Mixed sliding lateness under all 3 policies: size=4, slide=2, wm=4, ts=3 -> [0, 4) sealed, [2, 6) open
	pols := [LatePolicy.drop, .side_output, .fail]!
	for pol in pols {
		mut eng := new_window_engine(WindowConfig{
			kind:               .sliding
			clock_domain:       .event_time
			late_policy:        pol
			nan_policy:         .reject
			size:               4 * time.nanosecond
			slide:              2 * time.nanosecond
			allowed_lateness:   0
			max_active_windows: 8
			max_side_output:    4
		}) or {
			assert false
			return
		}
		mut b0 := eng.advance_watermark_ns(4) or {
			eng.destroy()
			assert false
			return
		}
		b0.destroy()

		if pol == .fail {
			if _ := eng.accept_ns(1, 3, 10.0) {
				eng.destroy()
				assert false
			} else {
				assert_err_code(err, err_late_data)
			}
			assert eng.active_window_count() == 0
			assert eng.stats().late_failed == 1
		} else {
			st := eng.accept_ns(1, 3, 10.0) or {
				eng.destroy()
				assert false
				return
			}
			assert st == .accepted
			assert eng.active_window_count() == 1
			assert eng.stats().partial_late_panes == 1
			if pol == .side_output {
				assert eng.side_output_count() == 1
				mut sb := eng.drain_side_output() or {
					eng.destroy()
					assert false
					return
				}
				assert sb.len() == 1
				sb.destroy()
			}
		}
		eng.destroy()
	}

	// Session exact gap boundary (gap - 1 merges, gap does not) + late firing + silent purge
	mut seng := new_window_engine(WindowConfig{
		kind:               .session
		clock_domain:       .event_time
		late_policy:        .drop
		nan_policy:         .reject
		session_gap:        5 * time.second
		allowed_lateness:   5 * time.second
		max_active_windows: 8
	}) or {
		assert false
		return
	}
	defer {
		seng.destroy()
	}
	_ = seng.accept_ns(1, 0, 10.0) or {
		assert false
		return
	}
	_ = seng.accept_ns(1, 5 * i64(time.second), 20.0) or {
		assert false
		return
	}
	assert seng.active_window_count() == 2
	_ = seng.accept_ns(1, 5 * i64(time.second) - 1, 30.0) or {
		assert false
		return
	}
	assert seng.active_window_count() == 1

	// Emit at 10s
	mut eb1 := seng.advance_watermark_ns(10 * i64(time.second)) or {
		assert false
		return
	}
	assert eb1.len() == 1
	r1 := eb1.at(0) or {
		eb1.destroy()
		assert false
		return
	}
	assert !r1.is_late_firing && r1.session_id == 1 && r1.stats.count() == 3
	eb1.destroy()
	st1 := seng.stats()
	assert st1.accepted == 3 && st1.windows_emitted == 1 && st1.late_firings == 0
		&& st1.windows_purged == 0

	// Late-but-allowed event extends session
	_ = seng.accept_ns(1, 9 * i64(time.second), 40.0) or {
		assert false
		return
	}
	mut eb2 := seng.advance_watermark_ns(14 * i64(time.second)) or {
		assert false
		return
	}
	assert eb2.len() == 1
	r2 := eb2.at(0) or {
		eb2.destroy()
		assert false
		return
	}
	assert r2.is_late_firing && r2.stats.count() == 4
	eb2.destroy()
	st2 := seng.stats()
	assert st2.accepted == 4 && st2.windows_emitted == 2 && st2.late_firings == 1
		&& st2.windows_purged == 0

	// Silent seal purge at 19s (end=14s + allowed=5s)
	mut eb3 := seng.advance_watermark_ns(19 * i64(time.second)) or {
		assert false
		return
	}
	assert eb3.len() == 0
	eb3.destroy()
	assert seng.active_window_count() == 0
	st3 := seng.stats()
	assert st3.accepted == 4 && st3.windows_emitted == 2 && st3.late_firings == 1
		&& st3.windows_purged == 1

	// Processing-time ManualClock
	t0 := clock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or {
		assert false
		return
	}
	mut mclk := clock.new_manual_clock(t0, 0) or {
		assert false
		return
	}
	defer {
		mclk.destroy()
	}
	mut peng := new_window_engine(WindowConfig{
		kind:               .tumbling
		clock_domain:       .processing_time
		late_policy:        .drop
		nan_policy:         .reject
		size:               10 * time.second
		max_active_windows: 4
	}) or {
		assert false
		return
	}
	defer {
		peng.destroy()
	}
	if _ := peng.accept_ns(1, 0, 1.0) {
		assert false
	} else {
		assert_err_code(err, err_clock_domain_mismatch)
	}
	_ = peng.accept_at_clock(1, &mclk, 10.0) or {
		assert false
		return
	}
	mclk.advance(5 * time.second) or {
		assert false
		return
	}
	_ = peng.accept_at_clock(1, &mclk, 20.0) or {
		assert false
		return
	}
	mut pb := peng.flush_all() or {
		assert false
		return
	}
	assert pb.len() == 1
	pb.destroy()
	assert peng.active_window_count() == 0
}

fn test_side_output_content_overflow_and_drain_reset() {
	mut eng := new_window_engine(WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        .side_output
		nan_policy:         .reject
		size:               10 * time.nanosecond
		allowed_lateness:   0
		max_active_windows: 4
		max_side_output:    1
	}) or {
		assert false
		return
	}
	defer {
		eng.destroy()
	}
	mut b0 := eng.advance_watermark_ns(20) or {
		assert false
		return
	}
	b0.destroy()

	st1 := eng.accept_ns(42, 5, 12.5) or {
		assert false
		return
	}
	assert st1 == .late_side_output
	assert eng.side_output_count() == 1
	assert eng.stats().late_side_output == 1

	// 2nd late event overflows max_side_output=1
	if _ := eng.accept_ns(42, 6, 99.0) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert eng.side_output_count() == 1
	assert eng.stats().late_side_output == 1

	mut sb1 := eng.drain_side_output() or {
		assert false
		return
	}
	assert sb1.len() == 1
	ev := sb1.at(0) or {
		sb1.destroy()
		assert false
		return
	}
	assert ev.key == 42 && ev.event_ns == 5 && ev.value == 12.5
	sb1.destroy()
	assert eng.side_output_count() == 0

	// 2nd drain returns empty
	mut sb2 := eng.drain_side_output() or {
		assert false
		return
	}
	assert sb2.len() == 0
	sb2.destroy()
}

fn test_sliding_max_active_windows_atomicity() {
	// size=4, slide=2 -> 2 panes per event. max_active_windows=3 allows key 1 (2 panes),
	// then key 2 needs 2 new panes (only 1 free) -> must fail atomically with err_limit_exceeded.
	mut eng := new_window_engine(WindowConfig{
		kind:               .sliding
		clock_domain:       .event_time
		late_policy:        .drop
		nan_policy:         .reject
		size:               4 * time.nanosecond
		slide:              2 * time.nanosecond
		max_active_windows: 3
	}) or {
		assert false
		return
	}
	defer {
		eng.destroy()
	}
	_ = eng.accept_ns(1, 3, 10.0) or {
		assert false
		return
	}
	assert eng.active_window_count() == 2

	if _ := eng.accept_ns(2, 3, 20.0) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert eng.active_window_count() == 2
	assert eng.stats().accepted == 1

	mut fb := eng.flush_all() or {
		assert false
		return
	}
	assert fb.len() == 2
	for i := 0; i < fb.len(); i++ {
		r := fb.at(i) or {
			fb.destroy()
			assert false
			return
		}
		assert r.key == 1 && r.stats.count() == 1
	}
	fb.destroy()
}

fn test_accept_events_atomic_success_and_rollback() {
	// 1. Uninitialized & clock domain mismatch & empty batch
	mut uninit := WindowEngine{}
	ev_empty := []WindowEvent{}
	if _ := uninit.accept_events_atomic(ev_empty) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}

	mut peng := new_window_engine(WindowConfig{
		kind:               .tumbling
		clock_domain:       .processing_time
		late_policy:        .drop
		nan_policy:         .reject
		size:               10 * time.nanosecond
		max_active_windows: 2
	}) or {
		assert false
		return
	}
	if _ := peng.accept_events_atomic(ev_empty) {
		peng.destroy()
		assert false
	} else {
		assert_err_code(err, err_clock_domain_mismatch)
	}
	peng.destroy()

	// 2. Success path with mixed sliding .side_output (verifies rep.accepted and rep.side_output_added)
	mut seng := new_window_engine(WindowConfig{
		kind:               .sliding
		clock_domain:       .event_time
		late_policy:        .side_output
		nan_policy:         .reject
		size:               4 * time.nanosecond
		slide:              2 * time.nanosecond
		allowed_lateness:   0
		max_active_windows: 8
		max_side_output:    4
	}) or {
		assert false
		return
	}
	defer {
		seng.destroy()
	}
	empty_rep := seng.accept_events_atomic(ev_empty) or {
		assert false
		return
	}
	assert empty_rep.accepted == 0 && empty_rep.side_output_added == 0

	mut b0 := seng.advance_watermark_ns(4) or {
		assert false
		return
	}
	b0.destroy()

	// ts=3 hits sealed [0,4) + open [2,6) -> accepted + 1 side_output_added
	// ts=5 hits open [2,6) + open [4,8) -> accepted + 0 side_output_added
	// ts=1 is fully late -> late_side_output + 1 side_output_added
	slide_evs := [
		WindowEvent{
			key:      1
			event_ns: 3
			value:    10.0
		},
		WindowEvent{
			key:      1
			event_ns: 5
			value:    20.0
		},
		WindowEvent{
			key:      1
			event_ns: 1
			value:    5.0
		},
	]
	defer {
		unsafe { slide_evs.free() }
	}
	rep := seng.accept_events_atomic(slide_evs) or {
		assert false
		return
	}
	assert rep.accepted == 2
	assert rep.late_dropped == 0
	assert rep.late_side_output == 1
	assert rep.side_output_added == 2
	assert seng.side_output_count() == 2

	// 3. Failure mid-batch on max_active_windows -> atomic rollback
	mut weng := new_window_engine(WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        .drop
		nan_policy:         .reject
		size:               10 * time.nanosecond
		max_active_windows: 1
	}) or {
		assert false
		return
	}
	defer {
		weng.destroy()
	}
	win_evs := [
		WindowEvent{
			key:      1
			event_ns: 2
			value:    10.0
		},
		WindowEvent{
			key:      2
			event_ns: 2
			value:    20.0
		},
	]
	defer {
		unsafe { win_evs.free() }
	}
	if _ := weng.accept_events_atomic(win_evs) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert weng.active_window_count() == 0
	assert weng.stats().accepted == 0
	mut fb := weng.flush_all() or {
		assert false
		return
	}
	assert fb.len() == 0
	fb.destroy()

	// 4. Failure mid-batch on max_side_output -> atomic rollback
	mut so_eng := new_window_engine(WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        .side_output
		nan_policy:         .reject
		size:               10 * time.nanosecond
		max_active_windows: 4
		max_side_output:    1
	}) or {
		assert false
		return
	}
	defer {
		so_eng.destroy()
	}
	mut bw1 := so_eng.advance_watermark_ns(20) or {
		assert false
		return
	}
	bw1.destroy()
	so_evs := [
		WindowEvent{
			key:      1
			event_ns: 25
			value:    10.0
		},
		WindowEvent{
			key:      1
			event_ns: 5
			value:    1.0
		},
		WindowEvent{
			key:      1
			event_ns: 6
			value:    2.0
		},
	]
	defer {
		unsafe { so_evs.free() }
	}
	if _ := so_eng.accept_events_atomic(so_evs) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert so_eng.active_window_count() == 0
	assert so_eng.side_output_count() == 0
	assert so_eng.stats().accepted == 0
	assert so_eng.stats().late_side_output == 0

	// 5. Failure mid-batch on .fail lateness -> atomic rollback
	mut f_eng := new_window_engine(WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        .fail
		nan_policy:         .reject
		size:               10 * time.nanosecond
		max_active_windows: 4
	}) or {
		assert false
		return
	}
	defer {
		f_eng.destroy()
	}
	mut bw2 := f_eng.advance_watermark_ns(20) or {
		assert false
		return
	}
	bw2.destroy()
	fail_evs := [
		WindowEvent{
			key:      1
			event_ns: 25
			value:    10.0
		},
		WindowEvent{
			key:      1
			event_ns: 5
			value:    1.0
		},
	]
	defer {
		unsafe { fail_evs.free() }
	}
	if _ := f_eng.accept_events_atomic(fail_evs) {
		assert false
	} else {
		assert_err_code(err, err_late_data)
	}
	assert f_eng.active_window_count() == 0
	assert f_eng.stats().accepted == 0
	assert f_eng.stats().late_failed == 0
}

fn (e &WindowEngine) assert_index_invariants_test() {
	mut used_cnt := 0
	mut first_linear_free := -1
	for i := 0; i < e.windows.len; i++ {
		w := i >> 6
		mask := u64(1) << u64(i & 63)
		is_free_bit := (e.free_bitmap[w] & mask) != 0
		if e.windows[i].used {
			used_cnt++
			assert !is_free_bit
			if e.cfg.kind != .session {
				assert e.find_window(e.windows[i].key, e.windows[i].span) == i
			}
		} else {
			assert is_free_bit
			if first_linear_free < 0 {
				first_linear_free = i
			}
		}
	}
	assert used_cnt == e.active_count
	// Prefix invariant on free_hint: 0 <= free_hint <= len and all prior words are 0.
	assert e.free_hint >= 0 && e.free_hint <= e.free_bitmap.len
	for u := 0; u < e.free_hint; u++ {
		assert e.free_bitmap[u] == 0
	}
	// find_free_slot() must agree identically with independent linear first-free scan.
	assert e.find_free_slot() == first_linear_free
	// Tail bits beyond max_active_windows in the last bitmap word must be 0.
	rem := e.cfg.max_active_windows % 64
	if rem != 0 {
		last_word := e.free_bitmap[e.free_bitmap.len - 1]
		tail_mask := ~((u64(1) << u64(rem)) - u64(1))
		assert (last_word & tail_mask) == 0
	}
	// Hash index live entry count must equal active_count with zero duplicates.
	if e.cfg.kind != .session {
		mut seen := []bool{len: e.windows.len, cap: e.windows.len}
		defer {
			unsafe { seen.free() }
		}
		mut indexed := 0
		for p := 0; p < e.hash_slots.len; p++ {
			slot := e.hash_slots[p]
			if slot >= 0 {
				assert slot < e.windows.len
				assert e.windows[slot].used
				assert !seen[slot]
				seen[slot] = true
				indexed++
			}
		}
		assert indexed == e.active_count
	}
}

fn test_ac44_bitmap_word_boundaries_and_backward_shift_churn() {
	caps := [1, 63, 64, 65, 127, 128, 129]!
	for cap in caps {
		mut eng := new_window_engine(WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			size:               10 * time.nanosecond
			allowed_lateness:   0
			max_active_windows: cap
		}) or {
			assert false
			return
		}
		// Fill to exact capacity across two epochs so half expire on wm=10.
		for k := 0; k < cap; k++ {
			ts := if (k & 1) == 0 { i64(5) } else { i64(15) }
			st := eng.accept_ns(u64(k + 1), ts, f64(k + 1)) or {
				eng.destroy()
				assert false
				return
			}
			assert st == .accepted
		}
		assert eng.active_window_count() == cap
		eng.assert_index_invariants_test()

		// Next distinct window must fail closed with err_limit_exceeded.
		if _ := eng.accept_ns(u64(cap + 100), 15, 99.0) {
			eng.destroy()
			assert false
			return
		} else {
			assert_err_code(err, err_limit_exceeded)
		}
		eng.assert_index_invariants_test()

		// Purge even keys at wm=10 (triggers backward-shift deletions across hash table & bitmap).
		mut b1 := eng.advance_watermark_ns(10) or {
			eng.destroy()
			assert false
			return
		}
		expected_evicted := (cap + 1) / 2
		assert b1.len() == expected_evicted
		b1.destroy()
		assert eng.active_window_count() == cap - expected_evicted
		eng.assert_index_invariants_test()

		// Update surviving odd keys (must still be found after backward-shift deletion!).
		for k := 1; k < cap; k += 2 {
			_ = eng.accept_ns(u64(k + 1), 16, 100.0) or {
				eng.destroy()
				assert false
				return
			}
		}
		// Reuse freed slots with new epoch [20, 30) keys.
		for k := 0; k < expected_evicted; k++ {
			_ = eng.accept_ns(u64(cap + k + 1), 25, 7.0) or {
				eng.destroy()
				assert false
				return
			}
		}
		assert eng.active_window_count() == cap
		eng.assert_index_invariants_test()

		mut bf := eng.flush_all() or {
			eng.destroy()
			assert false
			return
		}
		assert bf.len() == cap
		bf.destroy()
		assert eng.active_window_count() == 0
		assert eng.free_hint == 0
		eng.assert_index_invariants_test()
		eng.destroy()
	}

	// Overflow guard on huge max_active_windows and byte-footprint metadata cap (allocation-free)
	if mut bad := new_window_engine(WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        .drop
		nan_policy:         .reject
		size:               10 * time.nanosecond
		max_active_windows: max_int
	})
	{
		bad.destroy()
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	over_win_cap := int((u64(max_int) - 64) / u64(sizeof(ActiveWindow))) + 1
	if _ := check_window_engine_alloc_bounds(over_win_cap, 16, 1, 0, 0) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	over_side_cap := int((u64(max_int) - 64) / u64(sizeof(LateEvent))) + 1
	if _ := check_window_engine_alloc_bounds(1, 16, 1, over_side_cap, 0) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}

	// Session mode bitmap slot reuse across merges, purges, and accept_events_atomic rollback
	mut seng := new_window_engine(WindowConfig{
		kind:               .session
		clock_domain:       .event_time
		late_policy:        .fail
		nan_policy:         .reject
		session_gap:        10 * time.nanosecond
		allowed_lateness:   0
		max_active_windows: 65
	}) or {
		assert false
		return
	}
	defer {
		seng.destroy()
	}
	// Create 65 disjoint sessions across 2 bitmap words (keys 1..65)
	for k := 0; k < 65; k++ {
		_ = seng.accept_ns(u64(k + 1), i64(k * 20), 1.0) or {
			assert false
			return
		}
	}
	assert seng.active_window_count() == 65
	seng.assert_index_invariants_test()
	// Merge two sessions on key 1 after freeing one via watermark advance
	mut sb := seng.advance_watermark_ns(50) or {
		assert false
		return
	}
	sb.destroy()
	seng.assert_index_invariants_test()
	// Create two non-overlapping sessions on key 999 then bridge-merge them (releasing a slot in bitmap)
	_ = seng.accept_ns(999, 100, 10.0) or {
		assert false
		return
	}
	_ = seng.accept_ns(999, 115, 20.0) or {
		assert false
		return
	}
	before_merge := seng.active_window_count()
	_ = seng.accept_ns(999, 108, 15.0) or {
		assert false
		return
	}
	assert seng.active_window_count() == before_merge - 1
	seng.assert_index_invariants_test()

	// Atomic batch rollback on session late event preserves bitmap and late_failed == 0
	bad_sess := [
		WindowEvent{
			key:      888
			event_ns: 200
			value:    5.0
		},
		WindowEvent{
			key:      888
			event_ns: 10
			value:    1.0
		},
	]
	defer {
		unsafe { bad_sess.free() }
	}
	cnt_before := seng.active_window_count()
	if _ := seng.accept_events_atomic(bad_sess) {
		assert false
	} else {
		assert_err_code(err, err_late_data)
	}
	assert seng.active_window_count() == cnt_before
	assert seng.stats().late_failed == 0
	seng.assert_index_invariants_test()
}

fn (w &WatermarkTracker) assert_tree_invariants_test() {
	mut act := 0
	mut act_no_wm := 0
	for i := 0; i < w.sources.len; i++ {
		leaf := w.tree[w.leaf_base + i]
		if !w.sources[i].idle {
			act++
			if !w.sources[i].has_wm {
				act_no_wm++
				assert !leaf.valid
			} else {
				assert leaf.valid && leaf.val == w.sources[i].wm_ns
			}
		} else {
			assert !leaf.valid
		}
	}
	assert act == w.active_count
	assert act_no_wm == w.active_without_wm
	for i := w.sources.len; i < w.leaf_base; i++ {
		assert !w.tree[w.leaf_base + i].valid
	}
	for p := w.leaf_base - 1; p >= 1; p-- {
		exp := combine_wm_nodes(w.tree[p * 2], w.tree[p * 2 + 1])
		assert w.tree[p].valid == exp.valid && w.tree[p].val == exp.val
	}
}

fn test_ac45_watermark_tree_extremes_and_sentinel_free() {
	// Test non-power-of-two source_count=5 with real min_i64, 0, and max_i64 watermarks.
	mut wt := new_watermark_tracker(WatermarkConfig{
		source_count:         5
		max_out_of_orderness: 0
		order_policy:         .clamp_monotonic
	}) or {
		assert false
		return
	}
	defer {
		wt.destroy()
	}
	wt.assert_tree_invariants_test()

	// Observe min_i64, 0, max_i64, max_i64, max_i64 across 5 sources.
	r0 := wt.observe_ns(0, min_i64) or {
		assert false
		return
	}
	assert !r0.valid
	_ = wt.observe_ns(1, 0) or {
		assert false
		return
	}
	_ = wt.observe_ns(2, max_i64) or {
		assert false
		return
	}
	_ = wt.observe_ns(3, max_i64) or {
		assert false
		return
	}
	r4 := wt.observe_ns(4, max_i64) or {
		assert false
		return
	}
	assert r4.valid && r4.watermark_ns == min_i64
	wt.assert_tree_invariants_test()

	// Marking source 0 idle advances global watermark to 0 (distinguishing 0 from invalid!).
	ri0 := wt.set_source_idle(0, true) or {
		assert false
		return
	}
	assert ri0.valid && ri0.watermark_ns == 0
	// Repeated idle call must be idempotent on active_count / tree.
	ri0_dup := wt.set_source_idle(0, true) or {
		assert false
		return
	}
	assert ri0_dup.valid && ri0_dup.watermark_ns == 0
	wt.assert_tree_invariants_test()

	// Marking source 1 idle advances global watermark to exact max_i64!
	ri1 := wt.set_source_idle(1, true) or {
		assert false
		return
	}
	assert ri1.valid && ri1.watermark_ns == max_i64
	wt.assert_tree_invariants_test()

	// Marking all remaining sources idle holds exact max_i64!
	_ = wt.set_source_idle(2, true) or {
		assert false
		return
	}
	_ = wt.set_source_idle(3, true) or {
		assert false
		return
	}
	r_all := wt.set_source_idle(4, true) or {
		assert false
		return
	}
	assert r_all.valid && r_all.watermark_ns == max_i64
	wt.assert_tree_invariants_test()

	// Reactivating lagging min_i64 source holds max_i64 monotonically.
	r_back := wt.set_source_idle(0, false) or {
		assert false
		return
	}
	assert r_back.valid && r_back.watermark_ns == max_i64
	sr0 := wt.source_reading(0) or {
		assert false
		return
	}
	assert sr0.valid && sr0.watermark_ns == min_i64
	wt.assert_tree_invariants_test()

	// Overflow guard on observe_ns(min_i64) with disorder > 0 leaves tree untouched.
	mut wt_ov := new_watermark_tracker(WatermarkConfig{
		source_count:         2
		max_out_of_orderness: 10 * time.nanosecond
		order_policy:         .reject_regression
	}) or {
		assert false
		return
	}
	defer {
		wt_ov.destroy()
	}
	if _ := wt_ov.observe_ns(0, min_i64) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	wt_ov.assert_tree_invariants_test()
	assert wt_ov.active_without_wm == 2

	// Overflow guard on huge source_count and byte-footprint metadata cap (allocation-free)
	if mut wt_big := new_watermark_tracker(WatermarkConfig{
		source_count:         max_int
		max_out_of_orderness: 0
		order_policy:         .clamp_monotonic
	})
	{
		wt_big.destroy()
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	over_src_cap := int((u64(max_int) - 64) / u64(sizeof(WatermarkSourceState))) + 1
	if _ := check_watermark_alloc_bounds(over_src_cap, 2) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	over_tree_cap := int((u64(max_int) - 64) / u64(sizeof(WatermarkTreeNode))) + 1
	if _ := check_watermark_alloc_bounds(1, over_tree_cap) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
}

const swag_test_mod = u64(1_000_000_007)

struct SwagMat2 {
	a00 u64
	a01 u64
	a10 u64
	a11 u64
}

fn swag_mat2_mul(l SwagMat2, r SwagMat2) SwagMat2 {
	return SwagMat2{
		a00: (l.a00 * r.a00 + l.a01 * r.a10) % swag_test_mod
		a01: (l.a00 * r.a01 + l.a01 * r.a11) % swag_test_mod
		a10: (l.a10 * r.a00 + l.a11 * r.a10) % swag_test_mod
		a11: (l.a10 * r.a01 + l.a11 * r.a11) % swag_test_mod
	}
}

fn swag_min_i64(a i64, b i64) i64 {
	return if a <= b { a } else { b }
}

fn swag_max_i64(a i64, b i64) i64 {
	return if a >= b { a } else { b }
}

fn swag_gcd_u64(a u64, b u64) u64 {
	mut x := a
	mut y := b
	for y != 0 {
		t := x % y
		x = y
		y = t
	}
	return x
}

fn swag_max_u8(a u8, b u8) u8 {
	return if a >= b { a } else { b }
}

fn swag_min_i32(a i32, b i32) i32 {
	return if a <= b { a } else { b }
}

fn test_ac46_swag_fail_closed_and_noncommutative_and_narrow_scalars() {
	// Invalid configs & nil combine
	if mut s_zero := new_swag[i64](SwagConfig{ capacity: 0 }, swag_min_i64) {
		s_zero.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}
	if mut s_neg := new_swag[i64](SwagConfig{ capacity: -1 }, swag_min_i64) {
		s_neg.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}
	nil_fn := CombineFn[i64](unsafe { nil })
	if mut s_nil := new_swag[i64](SwagConfig{ capacity: 4 }, nil_fn) {
		s_nil.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}

	// Zero-value Swag fails closed and destroys idempotently
	mut z := Swag[i64]{}
	assert !z.is_valid() && z.len() == 0 && z.cap() == 0 && z.is_empty() && !z.is_full()
	z.clear()
	z.destroy()
	z.destroy()
	if _ := z.push(1) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.pop() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.query() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}

	// Capacity=1 boundary: empty -> push -> full reject -> query -> pop -> empty
	mut s1 := new_swag[i64](SwagConfig{ capacity: 1 }, swag_min_i64) or {
		assert false
		return
	}
	assert s1.is_valid() && s1.cap() == 1 && s1.is_empty() && !s1.is_full()
	if _ := s1.query() {
		s1.destroy()
		assert false
		return
	} else {
		assert_err_code(err, err_empty_window)
	}
	if _ := s1.pop() {
		s1.destroy()
		assert false
		return
	} else {
		assert_err_code(err, err_empty_window)
	}
	s1.push(42) or {
		s1.destroy()
		assert false
		return
	}
	assert s1.len() == 1 && s1.is_full()
	if _ := s1.push(99) {
		s1.destroy()
		assert false
		return
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert (s1.query() or { -1 }) == 42
	assert (s1.pop() or { -1 }) == 42
	assert s1.is_empty()
	s1.destroy()
	s1.destroy()

	// Explicit non-commutative 2x2 matrix order test across front_agg ⊗ back_agg!
	m_a := SwagMat2{
		a00: 1
		a01: 2
		a10: 0
		a11: 1
	}
	m_b := SwagMat2{
		a00: 1
		a01: 0
		a10: 3
		a11: 1
	}
	m_c := SwagMat2{
		a00: 2
		a01: 1
		a10: 1
		a11: 3
	}
	m_d := SwagMat2{
		a00: 4
		a01: 5
		a10: 2
		a11: 1
	}
	// Confirm non-commutativity of the chosen matrices.
	ab := swag_mat2_mul(m_a, m_b)
	ba := swag_mat2_mul(m_b, m_a)
	assert ab.a00 != ba.a00 || ab.a01 != ba.a01 || ab.a10 != ba.a10 || ab.a11 != ba.a11

	mut sm := new_swag[SwagMat2](SwagConfig{ capacity: 3 }, swag_mat2_mul) or {
		assert false
		return
	}
	defer {
		sm.destroy()
	}
	sm.push(m_a) or {
		assert false
		return
	}
	sm.push(m_b) or {
		assert false
		return
	}
	sm.push(m_c) or {
		assert false
		return
	}
	// Full -> back=[A,B,C], front=[]
	q_abc := sm.query() or {
		assert false
		return
	}
	exp_abc := swag_mat2_mul(swag_mat2_mul(m_a, m_b), m_c)
	assert q_abc == exp_abc

	// Pop A -> transfers [C, B] to front; back=[]
	popped_a := sm.pop() or {
		assert false
		return
	}
	assert popped_a == m_a
	q_bc := sm.query() or {
		assert false
		return
	}
	exp_bc := swag_mat2_mul(m_b, m_c)
	assert q_bc == exp_bc

	// Push D -> front=[C, B] (front_agg = B*C), back=[D] (back_agg = D)
	// Query MUST compute front_agg ⊗ back_agg = (B*C)*D, NOT D*(B*C)!
	sm.push(m_d) or {
		assert false
		return
	}
	q_bcd := sm.query() or {
		assert false
		return
	}
	exp_bcd := swag_mat2_mul(exp_bc, m_d)
	wrong_dbc := swag_mat2_mul(m_d, exp_bc)
	assert exp_bcd != wrong_dbc
	assert q_bcd == exp_bcd

	// clear() resets in O(1) while retaining capacity for reuse.
	sm.clear()
	assert sm.is_empty() && sm.cap() == 3
	sm.push(m_d) or {
		assert false
		return
	}
	assert (sm.query() or { SwagMat2{} }) == m_d

	// Non-invertible gcd(u64) sliding window
	mut sg := new_swag[u64](SwagConfig{ capacity: 3 }, swag_gcd_u64) or {
		assert false
		return
	}
	defer {
		sg.destroy()
	}
	sg.push(12) or {
		assert false
		return
	}
	sg.push(18) or {
		assert false
		return
	}
	sg.push(30) or {
		assert false
		return
	}
	assert (sg.query() or { 0 }) == 6
	_ = sg.pop() or {
		assert false
		return
	}
	sg.push(27) or {
		assert false
		return
	}
	// Active: [18, 30, 27] -> gcd = 3
	assert (sg.query() or { 0 }) == 3
}

fn swag_u8_query_isolated(s &Swag[u8]) u8 {
	return s.query() or {
		errors.destroy_error(err)
		return 0
	}
}

fn swag_u8_pop_isolated(mut s Swag[u8]) u8 {
	return s.pop() or {
		errors.destroy_error(err)
		return 0
	}
}

fn swag_i32_query_isolated(s &Swag[i32]) i32 {
	return s.query() or {
		errors.destroy_error(err)
		return 0
	}
}

fn swag_i32_pop_isolated(mut s Swag[i32]) i32 {
	return s.pop() or {
		errors.destroy_error(err)
		return 0
	}
}

fn test_ac46_swag_narrow_scalars_isolated() {
	// Narrow scalar types (u8, i32) with isolated Result unwraps under -gc none LSan (vlang/v#33658).
	mut su8 := new_swag[u8](SwagConfig{ capacity: 4 }, swag_max_u8) or {
		assert false
		return
	}
	defer {
		su8.destroy()
	}
	su8.push(5) or {
		assert false
		return
	}
	su8.push(200) or {
		assert false
		return
	}
	su8.push(17) or {
		assert false
		return
	}
	assert swag_u8_query_isolated(&su8) == 200
	assert swag_u8_pop_isolated(mut su8) == 5
	assert swag_u8_pop_isolated(mut su8) == 200
	assert swag_u8_query_isolated(&su8) == 17

	mut si32 := new_swag[i32](SwagConfig{ capacity: 4 }, swag_min_i32) or {
		assert false
		return
	}
	defer {
		si32.destroy()
	}
	si32.push(-10) or {
		assert false
		return
	}
	si32.push(4) or {
		assert false
		return
	}
	assert swag_i32_query_isolated(&si32) == -10
	assert swag_i32_pop_isolated(mut si32) == -10
	assert swag_i32_query_isolated(&si32) == 4
}

fn daba_u8_query_isolated(d &DabaLite[u8]) u8 {
	return d.query() or {
		errors.destroy_error(err)
		return 0
	}
}

fn daba_u8_pop_isolated(mut d DabaLite[u8]) u8 {
	return d.pop() or {
		errors.destroy_error(err)
		return 0
	}
}

fn test_ac47_daba_lite_fail_closed_noncommutative_and_boundaries() {
	// Invalid configs & nil combine
	if mut d0 := new_daba_lite[i64](DabaLiteConfig{ capacity: 0 }, swag_min_i64) {
		d0.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}
	if mut dn := new_daba_lite[i64](DabaLiteConfig{ capacity: -5 }, swag_min_i64) {
		dn.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}
	nil_fn := CombineFn[i64](unsafe { nil })
	if mut d_nil := new_daba_lite[i64](DabaLiteConfig{ capacity: 4 }, nil_fn) {
		d_nil.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}

	// Uninitialized zero-value fails closed & destroys idempotently
	mut z := DabaLite[i64]{}
	assert !z.is_valid() && z.len() == 0 && z.cap() == 0 && z.is_empty() && !z.is_full()
	z.clear()
	z.destroy()
	z.destroy()
	if _ := z.push(1) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.pop() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.query() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}

	// Capacity=1 full/empty wraparound boundary
	mut d1 := new_daba_lite[i64](DabaLiteConfig{ capacity: 1 }, swag_min_i64) or {
		assert false
		return
	}
	assert d1.is_valid() && d1.cap() == 1 && d1.is_empty() && !d1.is_full()
	if _ := d1.query() {
		d1.destroy()
		assert false
		return
	} else {
		assert_err_code(err, err_empty_window)
	}
	if _ := d1.pop() {
		d1.destroy()
		assert false
		return
	} else {
		assert_err_code(err, err_empty_window)
	}
	d1.push(42) or {
		d1.destroy()
		assert false
		return
	}
	assert d1.len() == 1 && d1.is_full()
	if _ := d1.push(99) {
		d1.destroy()
		assert false
		return
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert (d1.query() or { -1 }) == 42
	assert (d1.pop() or { -1 }) == 42
	assert d1.is_empty()
	d1.push(77) or {
		d1.destroy()
		assert false
		return
	}
	assert (d1.query() or { -1 }) == 77
	d1.destroy()
	d1.destroy()

	// Non-commutative 2x2 matrix parity across partial-flip & full-flip transitions
	m_a := SwagMat2{
		a00: 1
		a01: 2
		a10: 0
		a11: 1
	}
	m_b := SwagMat2{
		a00: 1
		a01: 0
		a10: 3
		a11: 1
	}
	m_c := SwagMat2{
		a00: 2
		a01: 1
		a10: 1
		a11: 3
	}
	m_d := SwagMat2{
		a00: 4
		a01: 5
		a10: 2
		a11: 1
	}
	mut dm := new_daba_lite[SwagMat2](DabaLiteConfig{ capacity: 4 }, swag_mat2_mul) or {
		assert false
		return
	}
	defer {
		dm.destroy()
	}
	dm.push(m_a) or {
		assert false
		return
	}
	dm.push(m_b) or {
		assert false
		return
	}
	dm.push(m_c) or {
		assert false
		return
	}
	assert dm.is_valid()
	assert (dm.query() or { SwagMat2{} }) == swag_mat2_mul(swag_mat2_mul(m_a, m_b), m_c)
	assert (dm.pop() or { SwagMat2{} }) == m_a
	dm.push(m_d) or {
		assert false
		return
	}
	exp_bcd := swag_mat2_mul(swag_mat2_mul(m_b, m_c), m_d)
	assert (dm.query() or { SwagMat2{} }) == exp_bcd
	assert dm.is_valid()
	dm.clear()
	assert dm.is_empty() && dm.cap() == 4
	dm.push(m_d) or {
		assert false
		return
	}
	assert (dm.query() or { SwagMat2{} }) == m_d

	// Narrow scalar u8 isolated Result unwraps under -gc none LSan
	mut du8 := new_daba_lite[u8](DabaLiteConfig{ capacity: 4 }, swag_max_u8) or {
		assert false
		return
	}
	defer {
		du8.destroy()
	}
	du8.push(5) or {
		assert false
		return
	}
	du8.push(200) or {
		assert false
		return
	}
	du8.push(17) or {
		assert false
		return
	}
	assert daba_u8_query_isolated(&du8) == 200
	assert daba_u8_pop_isolated(mut du8) == 5
	assert daba_u8_pop_isolated(mut du8) == 200
	assert daba_u8_query_isolated(&du8) == 17
}

fn fiba_u8_query_isolated(f &Fiba[u8]) u8 {
	return f.query() or {
		errors.destroy_error(err)
		return 0
	}
}

fn test_ac48_fiba_fail_closed_duplicates_eviction_and_range() {
	// Invalid configs & nil combine
	if mut f0 := new_fiba[i64](FibaConfig{ capacity: 0 }, swag_min_i64) {
		f0.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}
	if mut fb_ov := new_fiba[i64](FibaConfig{ capacity: max_int }, swag_min_i64) {
		fb_ov.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}
	nil_fn := CombineFn[i64](unsafe { nil })
	if mut f_nil := new_fiba[i64](FibaConfig{ capacity: 4 }, nil_fn) {
		f_nil.destroy()
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}

	// Uninitialized zero-value fails closed & destroys idempotently
	mut z := Fiba[i64]{}
	assert !z.is_valid() && z.len() == 0 && z.cap() == 0 && z.is_empty() && !z.is_full()
	z.clear()
	z.destroy()
	z.destroy()
	if _ := z.insert(10, 1) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.pop_oldest() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.evict_before(10) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.evict_timestamp(10) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.query() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}
	if _ := z.query_range(0, 10) {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}

	// Non-commutative duplicate timestamps + out-of-order + evict_before + evict_timestamp + query_range
	m_a := SwagMat2{
		a00: 1
		a01: 2
		a10: 0
		a11: 1
	}
	m_b := SwagMat2{
		a00: 1
		a01: 0
		a10: 3
		a11: 1
	}
	m_c := SwagMat2{
		a00: 2
		a01: 1
		a10: 1
		a11: 3
	}
	m_d := SwagMat2{
		a00: 4
		a01: 5
		a10: 2
		a11: 1
	}
	mut fb := new_fiba[SwagMat2](FibaConfig{ capacity: 4 }, swag_mat2_mul) or {
		assert false
		return
	}
	defer {
		fb.destroy()
	}
	if _ := fb.query() {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}
	if _ := fb.pop_oldest() {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}
	if _ := fb.evict_timestamp(100) {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}

	// Insert out of order with duplicate ts=200: (300, C), (100, A), (200, B), (200, D)
	// Sorted order MUST be: (100, A), (200, B), (200, D), (300, C)
	fb.insert(300, m_c) or {
		assert false
		return
	}
	fb.insert(100, m_a) or {
		assert false
		return
	}
	fb.insert(200, m_b) or {
		assert false
		return
	}
	fb.insert(200, m_d) or {
		assert false
		return
	}
	assert fb.len() == 4 && fb.is_full()
	// Full capacity rejects atomically
	if _ := fb.insert(400, m_a) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	exp_all := swag_mat2_mul(swag_mat2_mul(swag_mat2_mul(m_a, m_b), m_d), m_c)
	assert (fb.query() or { SwagMat2{} }) == exp_all
	assert (fb.peek_oldest() or { FibaEntry[SwagMat2]{} }).ts_ns == 100
	assert (fb.peek_newest() or { FibaEntry[SwagMat2]{} }).ts_ns == 300

	// Half-open query_range [200, 300) includes BOTH ts=200 entries (B*D) and excludes 300
	assert (fb.query_range(200, 300) or { SwagMat2{} }) == swag_mat2_mul(m_b, m_d)
	// Invalid range start >= end -> 50108; empty range -> 50111
	if _ := fb.query_range(200, 200) {
		assert false
	} else {
		assert_err_code(err, err_invalid_input)
	}
	if _ := fb.query_range(201, 300) {
		assert false
	} else {
		assert_err_code(err, err_empty_window)
	}

	// evict_timestamp(200) removes earliest duplicate (m_b), leaving (100, A), (200, D), (300, C)
	ev_b := fb.evict_timestamp(200) or {
		assert false
		return
	}
	assert ev_b.ts_ns == 200 && ev_b.value == m_b
	assert (fb.query() or { SwagMat2{} }) == swag_mat2_mul(swag_mat2_mul(m_a, m_d), m_c)

	// Missing timestamp -> 50108 leaving state untouched
	if _ := fb.evict_timestamp(999) {
		assert false
	} else {
		assert_err_code(err, err_invalid_input)
	}
	assert fb.len() == 3

	// evict_before(200) evicts strictly < 200 (only 100, NOT 200!)
	n_ev := fb.evict_before(200) or {
		assert false
		return
	}
	assert n_ev == 1 && fb.len() == 2
	assert (fb.query() or { SwagMat2{} }) == swag_mat2_mul(m_d, m_c)

	// clear() + reuse
	fb.clear()
	assert fb.is_empty() && fb.cap() == 4
	fb.insert(min_i64, m_a) or {
		assert false
		return
	}
	fb.insert(max_i64, m_b) or {
		assert false
		return
	}
	assert (fb.query() or { SwagMat2{} }) == swag_mat2_mul(m_a, m_b)

	// Narrow scalar u8 isolated unwrap
	mut fu8 := new_fiba[u8](FibaConfig{ capacity: 16 }, swag_max_u8) or {
		assert false
		return
	}
	defer {
		fu8.destroy()
	}
	for i := 0; i < 12; i++ {
		fu8.insert(i64(100 - i * 3), u8(i * 10 + 1)) or {
			assert false
			return
		}
	}
	assert fiba_u8_query_isolated(&fu8) == 111
}
