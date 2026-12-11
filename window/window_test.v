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
