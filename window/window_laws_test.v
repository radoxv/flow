module window

import base.errors
import math
import time

// Fixed-seed deterministic PRNG (SplitMix64) for reproducible law verification.
struct Prng {
mut:
	s u64
}

fn (mut p Prng) next() u64 {
	p.s += 0x9e3779b97f4a7c15
	mut z := p.s
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

fn floor_div_i64(a i64, b i64) i64 {
	mut q := a / b
	r := a % b
	if r != 0 && ((r < 0) != (b < 0)) {
		q--
	}
	return q
}

fn test_law_euclidean_tumbling_and_sliding_coverage() {
	mut rng := Prng{
		s: 0x4b01_2026_1211_0001
	}
	sizes := [i64(1), 7, 10, 1000]!
	slides := [i64(1), 3, 5, 250]!
	for sz in sizes {
		for off_idx in 0 .. 3 {
			off := if sz == 1 { i64(0) } else { (i64(off_idx) * 3) % sz }
			for _ in 0 .. 50 {
				raw := rng.next()
				ts := i64(raw % 200_000) - 100_000
				sp := tumbling_span(ts, sz, off) or {
					assert false
					return
				}
				assert sp.end_ns - sp.start_ns == sz
				assert sp.start_ns <= ts && ts < sp.end_ns
				assert (sp.start_ns - off) % sz == 0
			}
		}
		for sl in slides {
			if sl > sz {
				continue
			}
			off := if sl > 1 { sl - 1 } else { i64(0) }
			max_k := int(1 + (sz - 1) / sl)
			mut dst := []WindowSpan{len: max_k, cap: max_k}
			for _ in 0 .. 40 {
				raw := rng.next()
				ts := i64(raw % 200_000) - 100_000
				// Independent Euclidean oracle:
				// count = floor((ts - off) / sl) - floor((ts - off - sz) / sl)
				expected_k := int(floor_div_i64(ts - off, sl) - floor_div_i64(ts - off - sz,
					sl))
				got_k := sliding_spans_into(ts, sz, sl, off, mut dst) or {
					unsafe { dst.free() }
					assert false
					return
				}
				assert got_k == expected_k
				assert got_k >= 1 && got_k <= max_k
				for i := 0; i < got_k; i++ {
					assert dst[i].end_ns - dst[i].start_ns == sz
					assert dst[i].contains(ts)
					assert (dst[i].start_ns - off) % sl == 0
					if i > 0 {
						assert dst[i].start_ns == dst[i - 1].start_ns + sl
					}
				}
			}
			unsafe { dst.free() }
		}
	}
}

fn test_law_watermark_monotonicity_and_active_min_frontier() {
	mut rng := Prng{
		s: 0x4b02_2026_1211_0002
	}
	n_srcs := [1, 2, 4]!
	disorders := [i64(0), 100]!
	for n_src in n_srcs {
		for disorder in disorders {
			mut wt := new_watermark_tracker(WatermarkConfig{
				source_count:         n_src
				max_out_of_orderness: time.Duration(disorder)
				order_policy:         .clamp_monotonic
			}) or {
				assert false
				return
			}
			// Independent oracle state
			mut oracle_wm := []i64{len: n_src, cap: n_src}
			mut oracle_has := []bool{len: n_src, cap: n_src}
			mut oracle_idle := []bool{len: n_src, cap: n_src}
			mut oracle_global_has := false
			mut oracle_global := i64(0)

			for _ in 0 .. 120 {
				op := rng.next() % 5
				src := int(rng.next() % u64(n_src))
				if op == 0 {
					idle := (rng.next() % 2) == 0
					r := wt.set_source_idle(src, idle) or {
						assert false
						return
					}
					oracle_idle[src] = idle
					_ = r
				} else if op == 1 {
					wm_v := i64(rng.next() % 10_000) - 2_000
					_ = wt.advance_source_ns(src, wm_v) or {
						assert false
						return
					}
					oracle_idle[src] = false
					if !oracle_has[src] || wm_v > oracle_wm[src] {
						oracle_wm[src] = wm_v
						oracle_has[src] = true
					}
				} else {
					ev := i64(rng.next() % 10_000) - 2_000
					_ = wt.observe_ns(src, ev) or {
						assert false
						return
					}
					oracle_idle[src] = false
					cand := ev - disorder
					if !oracle_has[src] || cand > oracle_wm[src] {
						oracle_wm[src] = cand
						oracle_has[src] = true
					}
				}
				// Recompute independent oracle global watermark
				mut active := 0
				mut all_have := true
				mut min_w := i64(0)
				mut first := true
				for i := 0; i < n_src; i++ {
					if oracle_idle[i] {
						continue
					}
					active++
					if !oracle_has[i] {
						all_have = false
						break
					}
					if first || oracle_wm[i] < min_w {
						min_w = oracle_wm[i]
						first = false
					}
				}
				if active > 0 && all_have {
					if !oracle_global_has || min_w > oracle_global {
						oracle_global = min_w
						oracle_global_has = true
					}
				}
				if oracle_global_has {
					got := wt.current() or {
						assert false
						return
					}
					assert got == oracle_global
				} else {
					if _ := wt.current() {
						assert false
					}
				}
			}
			unsafe {
				oracle_wm.free()
				oracle_has.free()
				oracle_idle.free()
			}
			wt.destroy()
		}
	}
}

struct OracleInterval {
mut:
	start i64
	end   i64
	sum   f64
	cnt   u64
}

fn oracle_merge_sessions(events []i64, vals []f64, gap i64) []OracleInterval {
	// Sort a copy by start timestamp and merge adjacent overlapping intervals.
	mut order := []int{len: events.len, cap: events.len}
	for i := 0; i < events.len; i++ {
		order[i] = i
	}
	for i := 0; i < order.len; i++ {
		for j := i + 1; j < order.len; j++ {
			if events[order[j]] < events[order[i]] {
				tmp := order[i]
				order[i] = order[j]
				order[j] = tmp
			}
		}
	}
	mut out := []OracleInterval{cap: events.len}
	for idx in order {
		s := events[idx]
		e := s + gap
		v := vals[idx]
		if out.len == 0 || s >= out[out.len - 1].end {
			out << OracleInterval{
				start: s
				end:   e
				sum:   v
				cnt:   1
			}
		} else {
			if e > out[out.len - 1].end {
				out[out.len - 1].end = e
			}
			out[out.len - 1].sum += v
			out[out.len - 1].cnt++
		}
	}
	unsafe { order.free() }
	return out
}

fn test_law_session_merge_order_invariance() {
	mut rng := Prng{
		s: 0x4b03_2026_1211_0003
	}
	gap := i64(500)
	for _ in 0 .. 20 {
		n := 12
		mut ts := []i64{len: n, cap: n}
		mut vs := []f64{len: n, cap: n}
		for i := 0; i < n; i++ {
			ts[i] = i64(rng.next() % 3000)
			vs[i] = f64((i + 1) * 10)
		}
		expected := oracle_merge_sessions(ts, vs, gap)

		mut eng := new_window_engine(WindowConfig{
			kind:               .session
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			session_gap:        time.Duration(gap)
			max_active_windows: 32
		}) or {
			unsafe {
				ts.free()
				vs.free()
				expected.free()
			}
			assert false
			return
		}
		for i := 0; i < n; i++ {
			_ = eng.accept_ns(1, ts[i], vs[i]) or {
				eng.destroy()
				unsafe {
					ts.free()
					vs.free()
					expected.free()
				}
				assert false
				return
			}
		}
		mut batch := eng.flush_all() or {
			eng.destroy()
			unsafe {
				ts.free()
				vs.free()
				expected.free()
			}
			assert false
			return
		}
		assert batch.len() == expected.len
		for i := 0; i < expected.len; i++ {
			r := batch.at(i) or {
				batch.destroy()
				eng.destroy()
				unsafe {
					ts.free()
					vs.free()
					expected.free()
				}
				assert false
				return
			}
			assert r.span.start_ns == expected[i].start
			assert r.span.end_ns == expected[i].end
			assert r.stats.count() == expected[i].cnt
			assert math.abs((r.stats.sum() or { 0.0 }) - expected[i].sum) < 1e-9
		}
		batch.destroy()
		eng.destroy()
		unsafe {
			ts.free()
			vs.free()
			expected.free()
		}
	}
}

fn test_law_monoid_identity_associativity_commutativity() {
	mut rng := Prng{
		s: 0x4b04_2026_1211_0004
	}
	empty_i := new_int_aggregate()
	empty_s := new_stats_aggregate(.reject) or {
		assert false
		return
	}

	for _ in 0 .. 40 {
		mut ia := new_int_aggregate()
		mut ib := new_int_aggregate()
		mut ic := new_int_aggregate()
		mut sa := new_stats_aggregate(.reject) or {
			assert false
			return
		}
		mut sb := new_stats_aggregate(.reject) or {
			assert false
			return
		}
		mut sc := new_stats_aggregate(.reject) or {
			assert false
			return
		}

		for _ in 0 .. 5 {
			xi := i64(rng.next() % 2000) - 1000
			yi := i64(rng.next() % 2000) - 1000
			zi := i64(rng.next() % 2000) - 1000
			ia.add(xi) or {
				assert false
				return
			}
			ib.add(yi) or {
				assert false
				return
			}
			ic.add(zi) or {
				assert false
				return
			}
			sa.add(f64(xi)) or {
				assert false
				return
			}
			sb.add(f64(yi)) or {
				assert false
				return
			}
			sc.add(f64(zi)) or {
				assert false
				return
			}
		}

		// IntAggregate identity & associativity
		ia_id := ia.merge(empty_i) or {
			assert false
			return
		}
		assert ia_id.count() == ia.count() && ia_id.sum() == ia.sum()
		ab_i := ia.merge(ib) or {
			assert false
			return
		}
		ab_c_i := ab_i.merge(ic) or {
			assert false
			return
		}
		bc_i := ib.merge(ic) or {
			assert false
			return
		}
		a_bc_i := ia.merge(bc_i) or {
			assert false
			return
		}
		assert ab_c_i.count() == a_bc_i.count() && ab_c_i.sum() == a_bc_i.sum()
		assert (ab_c_i.min() or { 0 }) == (a_bc_i.min() or { 1 })
		assert (ab_c_i.max() or { 0 }) == (a_bc_i.max() or { 1 })

		// StatsAggregate identity, associativity, commutativity
		sa_id := sa.merge(empty_s) or {
			assert false
			return
		}
		assert sa_id.count() == sa.count()
		ab_s := sa.merge(sb) or {
			assert false
			return
		}
		ba_s := sb.merge(sa) or {
			assert false
			return
		}
		assert math.abs((ab_s.mean() or { 0.0 }) - (ba_s.mean() or { 1.0 })) < 1e-12
		assert math.abs((ab_s.variance(1) or { 0.0 }) - (ba_s.variance(1) or { 1.0 })) < 1e-9

		ab_c_s := ab_s.merge(sc) or {
			assert false
			return
		}
		bc_s := sb.merge(sc) or {
			assert false
			return
		}
		a_bc_s := sa.merge(bc_s) or {
			assert false
			return
		}
		assert ab_c_s.count() == a_bc_s.count()
		assert math.abs((ab_c_s.mean() or { 0.0 }) - (a_bc_s.mean() or { 1.0 })) < 1e-12
		assert math.abs((ab_c_s.variance(0) or { 0.0 }) - (a_bc_s.variance(0) or { 1.0 })) < 1e-9
	}
}

struct KeyedOracleInterval {
mut:
	key   u64
	start i64
	end   i64
	sum   f64
	cnt   u64
}

fn test_law_multi_key_session_isolation() {
	mut rng := Prng{
		s: 0x4b05_2026_1211_0005
	}
	gap := i64(500)
	for _ in 0 .. 15 {
		n := 18
		mut eng := new_window_engine(WindowConfig{
			kind:               .session
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			session_gap:        time.Duration(gap)
			max_active_windows: 64
		}) or {
			assert false
			return
		}
		mut all_expected := []KeyedOracleInterval{cap: n}
		mut key_ts := [3][]i64{}
		mut key_vs := [3][]f64{}
		for k in 0 .. 3 {
			key_ts[k] = []i64{cap: n}
			key_vs[k] = []f64{cap: n}
		}
		for i := 0; i < n; i++ {
			k_idx := int(rng.next() % 3)
			k_val := u64(k_idx + 1)
			ts := i64(rng.next() % 2500)
			val := f64((i + 1) * 7)
			key_ts[k_idx] << ts
			key_vs[k_idx] << val
			_ = eng.accept_ns(k_val, ts, val) or {
				eng.destroy()
				for k in 0 .. 3 {
					unsafe {
						key_ts[k].free()
						key_vs[k].free()
					}
				}
				unsafe { all_expected.free() }
				assert false
				return
			}
		}
		for k in 0 .. 3 {
			per_k := oracle_merge_sessions(key_ts[k], key_vs[k], gap)
			for iv in per_k {
				all_expected << KeyedOracleInterval{
					key:   u64(k + 1)
					start: iv.start
					end:   iv.end
					sum:   iv.sum
					cnt:   iv.cnt
				}
			}
			unsafe {
				per_k.free()
				key_ts[k].free()
				key_vs[k].free()
			}
		}
		// Sort expected by (end, start, key) matching WindowBatch order
		for i := 0; i < all_expected.len; i++ {
			for j := i + 1; j < all_expected.len; j++ {
				a := all_expected[i]
				b := all_expected[j]
				swap := b.end < a.end || (b.end == a.end && b.start < a.start)
					|| (b.end == a.end && b.start == a.start && b.key < a.key)
				if swap {
					all_expected[i] = b
					all_expected[j] = a
				}
			}
		}
		mut batch := eng.flush_all() or {
			eng.destroy()
			unsafe { all_expected.free() }
			assert false
			return
		}
		assert batch.len() == all_expected.len
		for i := 0; i < all_expected.len; i++ {
			r := batch.at(i) or {
				batch.destroy()
				eng.destroy()
				unsafe { all_expected.free() }
				assert false
				return
			}
			exp := all_expected[i]
			assert r.key == exp.key
			assert r.session_id >= 1
			assert r.span.start_ns == exp.start
			assert r.span.end_ns == exp.end
			assert r.stats.count() == exp.cnt
			assert math.abs((r.stats.sum() or { 0.0 }) - exp.sum) < 1e-9
		}
		batch.destroy()
		eng.destroy()
		unsafe { all_expected.free() }
	}
}

fn test_law_int_aggregate_scalar_oracle_and_overflow() {
	mut rng := Prng{
		s: 0x4b06_2026_1211_0006
	}
	for _ in 0 .. 40 {
		mut ia := new_int_aggregate()
		mut ib := new_int_aggregate()
		mut scalar_cnt := u64(0)
		mut scalar_sum := i64(0)
		mut scalar_min := max_i64
		mut scalar_max := min_i64
		for _ in 0 .. 8 {
			x := i64(rng.next() % 100_000) - 50_000
			y := i64(rng.next() % 100_000) - 50_000
			ia.add(x) or {
				assert false
				return
			}
			ib.add(y) or {
				assert false
				return
			}
			scalar_cnt += 2
			scalar_sum += x + y
			if x < scalar_min {
				scalar_min = x
			}
			if y < scalar_min {
				scalar_min = y
			}
			if x > scalar_max {
				scalar_max = x
			}
			if y > scalar_max {
				scalar_max = y
			}
		}
		merged := ia.merge(ib) or {
			assert false
			return
		}
		assert merged.count() == scalar_cnt
		assert merged.sum() == scalar_sum
		assert (merged.min() or { 0 }) == scalar_min
		assert (merged.max() or { 0 }) == scalar_max
	}

	// IntAggregate.merge overflow (50109) atomicity
	mut a_ov := new_int_aggregate()
	mut b_ov := new_int_aggregate()
	a_ov.add(max_i64) or {
		assert false
		return
	}
	b_ov.add(1) or {
		assert false
		return
	}
	if _ := a_ov.merge(b_ov) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_overflow
	}
	assert a_ov.count() == 1 && a_ov.sum() == max_i64
	assert b_ov.count() == 1 && b_ov.sum() == 1
}

// --- AC-44 Differential Oracle (plain linear scan, zero hash/bitmap) ---

struct OracleWinSlot {
mut:
	used           bool
	key            u64
	span           WindowSpan
	stats          StatsAggregate
	dirty          bool
	has_emitted    bool
	is_late_firing bool
}

struct OracleWindowModel {
	cfg WindowConfig
mut:
	has_wm                bool
	wm_ns                 i64
	active_count          int
	side_output           []LateEvent
	windows               []OracleWinSlot
	st_accepted           u64
	st_late_dropped       u64
	st_late_side_output   u64
	st_late_failed        u64
	st_partial_late_panes u64
	st_windows_emitted    u64
	st_late_firings       u64
	st_windows_purged     u64
}

fn new_oracle_window_model(cfg WindowConfig) OracleWindowModel {
	return OracleWindowModel{
		cfg:         cfg
		windows:     []OracleWinSlot{len: cfg.max_active_windows, cap: cfg.max_active_windows}
		side_output: []LateEvent{cap: if cfg.max_side_output > 0 { cfg.max_side_output } else { 1 }}
	}
}

fn (mut m OracleWindowModel) destroy() {
	if m.windows.cap > 0 {
		unsafe { m.windows.free() }
	}
	if m.side_output.cap > 0 {
		unsafe { m.side_output.free() }
	}
}

fn oracle_clone_model(m OracleWindowModel) OracleWindowModel {
	mut out := OracleWindowModel{
		cfg:                   m.cfg
		has_wm:                m.has_wm
		wm_ns:                 m.wm_ns
		active_count:          m.active_count
		st_accepted:           m.st_accepted
		st_late_dropped:       m.st_late_dropped
		st_late_side_output:   m.st_late_side_output
		st_late_failed:        m.st_late_failed
		st_partial_late_panes: m.st_partial_late_panes
		st_windows_emitted:    m.st_windows_emitted
		st_late_firings:       m.st_late_firings
		st_windows_purged:     m.st_windows_purged
		windows:               []OracleWinSlot{len: m.windows.len, cap: m.windows.len}
		side_output:           []LateEvent{cap: if m.cfg.max_side_output > 0 {
			m.cfg.max_side_output
		} else {
			1
		}}
	}
	for i := 0; i < m.windows.len; i++ {
		out.windows[i] = m.windows[i]
	}
	for i := 0; i < m.side_output.len; i++ {
		out.side_output << m.side_output[i]
	}
	return out
}

fn (m &OracleWindowModel) find_linear(key u64, sp WindowSpan) int {
	for i := 0; i < m.windows.len; i++ {
		if m.windows[i].used && m.windows[i].key == key && m.windows[i].span.equals(sp) {
			return i
		}
	}
	return -1
}

fn (m &OracleWindowModel) free_linear() int {
	for i := 0; i < m.windows.len; i++ {
		if !m.windows[i].used {
			return i
		}
	}
	return -1
}

fn oracle_is_sealed(end_ns i64, allowed_lateness i64, wm_ns i64) bool {
	if allowed_lateness > 0 && end_ns > max_i64 - allowed_lateness {
		return false
	}
	return wm_ns >= end_ns + allowed_lateness
}

fn oracle_sort_results(mut a []WindowResult) {
	for i := 0; i < a.len; i++ {
		for j := i + 1; j < a.len; j++ {
			x := a[i]
			y := a[j]
			swap := y.span.end_ns < x.span.end_ns
				|| (y.span.end_ns == x.span.end_ns && y.span.start_ns < x.span.start_ns)
				|| (y.span.end_ns == x.span.end_ns && y.span.start_ns == x.span.start_ns
					&& y.key < x.key)
			if swap {
				a[i] = y
				a[j] = x
			}
		}
	}
}

fn (mut m OracleWindowModel) accept_ns(key u64, ts_ns i64, value f64) (AcceptStatus, int) {
	lat := i64(m.cfg.allowed_lateness)
	if m.cfg.kind == .tumbling {
		sp := tumbling_span(ts_ns, i64(m.cfg.size), i64(m.cfg.offset)) or {
			code := errors.code_of(err)
			errors.destroy_error(err)
			return .unset, code
		}
		if m.has_wm && oracle_is_sealed(sp.end_ns, lat, m.wm_ns) {
			return m.handle_late(key, ts_ns, value)
		}
		idx := m.find_linear(key, sp)
		if idx >= 0 {
			m.windows[idx].stats.add(value) or {
				code := errors.code_of(err)
				errors.destroy_error(err)
				return .unset, code
			}
			m.windows[idx].dirty = true
			if m.windows[idx].has_emitted {
				m.windows[idx].is_late_firing = true
			}
			m.st_accepted++
			return .accepted, 0
		}
		fi := m.free_linear()
		if fi < 0 {
			return .unset, err_limit_exceeded
		}
		mut st := new_stats_aggregate(m.cfg.nan_policy) or {
			errors.destroy_error(err)
			return .unset, err_invalid_config
		}
		st.add(value) or {
			code := errors.code_of(err)
			errors.destroy_error(err)
			return .unset, code
		}
		m.windows[fi] = OracleWinSlot{
			used:  true
			key:   key
			span:  sp
			stats: st
			dirty: true
		}
		m.active_count++
		m.st_accepted++
		return .accepted, 0
	}
	// Sliding
	max_p := int(1 + (i64(m.cfg.size) - 1) / i64(m.cfg.slide))
	mut spans := []WindowSpan{len: max_p, cap: max_p}
	defer {
		unsafe { spans.free() }
	}
	n := sliding_spans_into(ts_ns, i64(m.cfg.size), i64(m.cfg.slide), i64(m.cfg.offset), mut
		spans) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return .unset, code
	}
	mut sealed := 0
	mut open := 0
	mut needed := 0
	for i := 0; i < n; i++ {
		if m.has_wm && oracle_is_sealed(spans[i].end_ns, lat, m.wm_ns) {
			sealed++
		} else {
			open++
			if m.find_linear(key, spans[i]) < 0 {
				needed++
			}
		}
	}
	if open == 0 {
		return m.handle_late(key, ts_ns, value)
	}
	if sealed > 0 {
		if m.cfg.late_policy == .fail {
			m.st_late_failed++
			return .unset, err_late_data
		}
		if m.cfg.late_policy == .side_output && m.side_output.len >= m.cfg.max_side_output {
			return .unset, err_limit_exceeded
		}
	}
	if needed > m.cfg.max_active_windows - m.active_count {
		return .unset, err_limit_exceeded
	}
	for i := 0; i < n; i++ {
		if m.has_wm && oracle_is_sealed(spans[i].end_ns, lat, m.wm_ns) {
			continue
		}
		idx := m.find_linear(key, spans[i])
		if idx >= 0 {
			m.windows[idx].stats.add(value) or {
				code := errors.code_of(err)
				errors.destroy_error(err)
				return .unset, code
			}
			m.windows[idx].dirty = true
			if m.windows[idx].has_emitted {
				m.windows[idx].is_late_firing = true
			}
		} else {
			fi := m.free_linear()
			mut st := new_stats_aggregate(m.cfg.nan_policy) or {
				errors.destroy_error(err)
				return .unset, err_invalid_config
			}
			st.add(value) or {
				code := errors.code_of(err)
				errors.destroy_error(err)
				return .unset, code
			}
			m.windows[fi] = OracleWinSlot{
				used:  true
				key:   key
				span:  spans[i]
				stats: st
				dirty: true
			}
			m.active_count++
		}
	}
	if sealed > 0 {
		if m.cfg.late_policy == .side_output {
			m.side_output << LateEvent{
				key:      key
				event_ns: ts_ns
				value:    value
			}
			m.st_late_side_output++
		}
		m.st_partial_late_panes += u64(sealed)
	}
	m.st_accepted++
	return .accepted, 0
}

fn (mut m OracleWindowModel) handle_late(key u64, ts_ns i64, value f64) (AcceptStatus, int) {
	match m.cfg.late_policy {
		.drop {
			m.st_late_dropped++
			return .late_dropped, 0
		}
		.side_output {
			if m.side_output.len >= m.cfg.max_side_output {
				return .unset, err_limit_exceeded
			}
			m.side_output << LateEvent{
				key:      key
				event_ns: ts_ns
				value:    value
			}
			m.st_late_side_output++
			return .late_side_output, 0
		}
		.fail {
			m.st_late_failed++
			return .unset, err_late_data
		}
		.unset {
			return .unset, err_invalid_config
		}
	}
}

fn (mut m OracleWindowModel) advance_wm(wm_ns i64) []WindowResult {
	mut out := []WindowResult{cap: m.active_count + 1}
	for i := 0; i < m.windows.len; i++ {
		if m.windows[i].used && m.windows[i].dirty && wm_ns >= m.windows[i].span.end_ns {
			out << WindowResult{
				key:            m.windows[i].key
				span:           m.windows[i].span
				stats:          m.windows[i].stats
				is_late_firing: m.windows[i].is_late_firing
			}
		}
	}
	oracle_sort_results(mut out)
	m.wm_ns = wm_ns
	m.has_wm = true
	lat := i64(m.cfg.allowed_lateness)
	for i := 0; i < m.windows.len; i++ {
		if !m.windows[i].used {
			continue
		}
		if m.windows[i].dirty && wm_ns >= m.windows[i].span.end_ns {
			m.windows[i].dirty = false
			m.windows[i].has_emitted = true
			m.st_windows_emitted++
			if m.windows[i].is_late_firing {
				m.st_late_firings++
				m.windows[i].is_late_firing = false
			}
		}
		if oracle_is_sealed(m.windows[i].span.end_ns, lat, wm_ns) {
			m.windows[i] = OracleWinSlot{}
			m.active_count--
			m.st_windows_purged++
		}
	}
	return out
}

fn (mut m OracleWindowModel) flush_all() []WindowResult {
	mut out := []WindowResult{cap: m.active_count + 1}
	for i := 0; i < m.windows.len; i++ {
		if !m.windows[i].used {
			continue
		}
		if m.windows[i].dirty {
			out << WindowResult{
				key:            m.windows[i].key
				span:           m.windows[i].span
				stats:          m.windows[i].stats
				is_late_firing: m.windows[i].is_late_firing
			}
			m.st_windows_emitted++
			if m.windows[i].is_late_firing {
				m.st_late_firings++
			}
		}
		m.windows[i] = OracleWinSlot{}
		m.active_count--
		m.st_windows_purged++
	}
	oracle_sort_results(mut out)
	return out
}

fn (oracle &OracleWindowModel) assert_parity(active_cnt int, side_cnt int, st WindowStats) {
	assert active_cnt == oracle.active_count
	assert side_cnt == oracle.side_output.len
	assert st.accepted == oracle.st_accepted
	assert st.late_dropped == oracle.st_late_dropped
	assert st.late_side_output == oracle.st_late_side_output
	assert st.late_failed == oracle.st_late_failed
	assert st.partial_late_panes == oracle.st_partial_late_panes
	assert st.windows_emitted == oracle.st_windows_emitted
	assert st.late_firings == oracle.st_late_firings
	assert st.windows_purged == oracle.st_windows_purged
}

fn test_law_ac44_window_engine_differential_oracle() {
	mut rng := Prng{
		s: 0x4b44_2026_1215_0044
	}
	configs := [
		WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			size:               100 * time.nanosecond
			allowed_lateness:   50 * time.nanosecond
			max_active_windows: 65
		},
		WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .side_output
			nan_policy:         .reject
			size:               100 * time.nanosecond
			allowed_lateness:   0
			max_active_windows: 16
			max_side_output:    12
		},
		WindowConfig{
			kind:               .sliding
			clock_domain:       .event_time
			late_policy:        .side_output
			nan_policy:         .reject
			size:               300 * time.nanosecond
			slide:              100 * time.nanosecond
			allowed_lateness:   50 * time.nanosecond
			max_active_windows: 64
			max_side_output:    20
		},
		WindowConfig{
			kind:               .sliding
			clock_domain:       .event_time
			late_policy:        .fail
			nan_policy:         .reject
			size:               200 * time.nanosecond
			slide:              100 * time.nanosecond
			allowed_lateness:   0
			max_active_windows: 20
		},
	]!
	for cfg in configs {
		mut eng := new_window_engine(cfg) or {
			assert false
			return
		}
		mut oracle := new_oracle_window_model(cfg)
		mut wm := i64(0)
		for step := 0; step < 300; step++ {
			op := rng.next() % 10
			if op == 0 {
				// Advance watermark
				wm += i64(rng.next() % 150)
				mut got := eng.advance_watermark_ns(wm) or {
					eng.destroy()
					oracle.destroy()
					assert false
					return
				}
				exp := oracle.advance_wm(wm)
				assert got.len() == exp.len
				for i := 0; i < exp.len; i++ {
					gr := got.at(i) or {
						got.destroy()
						unsafe { exp.free() }
						eng.destroy()
						oracle.destroy()
						assert false
						return
					}
					assert gr.key == exp[i].key
					assert gr.span.equals(exp[i].span)
					assert gr.stats.count() == exp[i].stats.count()
					assert gr.is_late_firing == exp[i].is_late_firing
					assert math.abs((gr.stats.sum() or { 0.0 }) - (exp[i].stats.sum() or { 0.0 })) < 1e-9
				}
				got.destroy()
				unsafe { exp.free() }
			} else if op == 1 {
				// Atomic batch of 3 events (may succeed or rollback atomically)
				mut batch_evs := []WindowEvent{len: 3, cap: 3}
				for j := 0; j < 3; j++ {
					batch_evs[j] = WindowEvent{
						key:      (rng.next() % 24) + 1
						event_ns: wm + i64(rng.next() % 400) - 180
						value:    f64((step + j) % 50)
					}
				}
				mut staged := oracle_clone_model(oracle)
				mut oracle_err := 0
				for ev in batch_evs {
					_, c := staged.accept_ns(ev.key, ev.event_ns, ev.value)
					if c != 0 {
						oracle_err = c
						break
					}
				}
				if _ := eng.accept_events_atomic(batch_evs) {
					assert oracle_err == 0
					oracle.destroy()
					oracle = staged
				} else {
					got_code := errors.code_of(err)
					errors.destroy_error(err)
					assert got_code == oracle_err
					staged.destroy()
				}
				unsafe { batch_evs.free() }
			} else if op == 2 && cfg.late_policy == .side_output {
				// Drain side output
				mut sb := eng.drain_side_output() or {
					eng.destroy()
					oracle.destroy()
					assert false
					return
				}
				assert sb.len() == oracle.side_output.len
				for i := 0; i < oracle.side_output.len; i++ {
					sev := sb.at(i) or {
						sb.destroy()
						eng.destroy()
						oracle.destroy()
						assert false
						return
					}
					assert sev.key == oracle.side_output[i].key
					assert sev.event_ns == oracle.side_output[i].event_ns
					assert sev.value == oracle.side_output[i].value
				}
				sb.destroy()
				oracle.side_output.clear()
			} else {
				// Single event accept_ns
				key := (rng.next() % 30) + 1
				ts := wm + i64(rng.next() % 400) - 180
				val := f64(int(rng.next() % 200) - 100)
				exp_st, exp_code := oracle.accept_ns(key, ts, val)
				if got_st := eng.accept_ns(key, ts, val) {
					assert exp_code == 0 && got_st == exp_st
				} else {
					got_code := errors.code_of(err)
					errors.destroy_error(err)
					assert got_code == exp_code
				}
			}
			oracle.assert_parity(eng.active_window_count(), eng.side_output_count(), eng.stats())
		}
		// Compare every surviving dirty window on final flush_all().
		mut got_final := eng.flush_all() or {
			eng.destroy()
			oracle.destroy()
			assert false
			return
		}
		exp_final := oracle.flush_all()
		assert got_final.len() == exp_final.len
		for i := 0; i < exp_final.len; i++ {
			gr := got_final.at(i) or {
				got_final.destroy()
				unsafe { exp_final.free() }
				eng.destroy()
				oracle.destroy()
				assert false
				return
			}
			assert gr.key == exp_final[i].key
			assert gr.span.equals(exp_final[i].span)
			assert gr.stats.count() == exp_final[i].stats.count()
			assert gr.is_late_firing == exp_final[i].is_late_firing
			assert math.abs((gr.stats.sum() or { 0.0 }) - (exp_final[i].stats.sum() or { 0.0 })) < 1e-9
		}
		got_final.destroy()
		unsafe { exp_final.free() }
		oracle.assert_parity(eng.active_window_count(), eng.side_output_count(), eng.stats())
		eng.destroy()
		oracle.destroy()
	}
}

// --- AC-45 Differential Oracle (extreme bounds + non-power-of-two partition counts) ---

fn test_law_ac45_watermark_tree_differential_oracle_extremes() {
	mut rng := Prng{
		s: 0x4b45_2026_1215_0045
	}
	counts := [1, 2, 3, 5, 7, 16, 63, 64, 65]!
	extremes := [min_i64, min_i64 + 1, i64(-1), i64(0), i64(1), max_i64 - 1, max_i64]!
	for n_src in counts {
		mut wt := new_watermark_tracker(WatermarkConfig{
			source_count:         n_src
			max_out_of_orderness: 0
			order_policy:         .clamp_monotonic
		}) or {
			assert false
			return
		}
		mut o_wm := []i64{len: n_src, cap: n_src}
		mut o_has := []bool{len: n_src, cap: n_src}
		mut o_idle := []bool{len: n_src, cap: n_src}
		mut o_ghas := false
		mut o_gval := i64(0)

		// Phase 1: missing-watermark phase until the last active source observes.
		for s := 0; s < n_src; s++ {
			init_val := if s == 0 {
				min_i64
			} else if s == n_src - 1 {
				i64(0)
			} else {
				i64(-10_000) + i64(s) * 10
			}
			r_init := wt.observe_ns(s, init_val) or {
				assert false
				return
			}
			o_wm[s] = init_val
			o_has[s] = true
			if s < n_src - 1 {
				assert !r_init.valid
				if _ := wt.current() {
					assert false
				}
			} else {
				o_ghas = true
				o_gval = min_i64
				assert r_init.valid && r_init.watermark_ns == min_i64
			}
		}

		// Phase 2: randomized churn including min_i64/0/max_i64 and idle/active toggles.
		mut valid_obs := 0
		mut global_advances := 0
		for step := 0; step < 300; step++ {
			op := rng.next() % 6
			src := int(rng.next() % u64(n_src))
			if op == 0 {
				idle := (rng.next() & 1) == 0
				_ = wt.set_source_idle(src, idle) or {
					assert false
					return
				}
				o_idle[src] = idle
			} else {
				// Periodically advance the current minimum source so global watermark genuinely moves even for P=65.
				mut target_src := src
				mut val := if (rng.next() % 4) == 0 {
					extremes[int(rng.next() % u64(extremes.len))]
				} else {
					i64(rng.next() % 100_000) - 50_000
				}
				if step % 15 == 0 {
					mut min_idx := -1
					for i := 0; i < n_src; i++ {
						if !o_idle[i] && (min_idx < 0 || o_wm[i] < o_wm[min_idx]) {
							min_idx = i
						}
					}
					if min_idx >= 0 {
						target_src = min_idx
						val = if o_wm[min_idx] < i64(500_000) {
							o_wm[min_idx] + 1000
						} else {
							max_i64
						}
					}
				}
				if op == 1 {
					_ = wt.advance_source_ns(target_src, val) or {
						assert false
						return
					}
				} else {
					_ = wt.observe_ns(target_src, val) or {
						assert false
						return
					}
				}
				o_idle[target_src] = false
				if !o_has[target_src] || val > o_wm[target_src] {
					o_wm[target_src] = val
					o_has[target_src] = true
				}
				sr := wt.source_reading(target_src) or {
					assert false
					return
				}
				assert sr.valid == o_has[target_src] && sr.watermark_ns == o_wm[target_src]
			}
			// Independent linear oracle recomputation
			mut act := 0
			mut all_have := true
			mut min_w := i64(0)
			mut first := true
			for i := 0; i < n_src; i++ {
				if o_idle[i] {
					continue
				}
				act++
				if !o_has[i] {
					all_have = false
					break
				}
				if first || o_wm[i] < min_w {
					min_w = o_wm[i]
					first = false
				}
			}
			if act > 0 && all_have {
				if !o_ghas || min_w > o_gval {
					if o_ghas && min_w > o_gval {
						global_advances++
					}
					o_gval = min_w
					o_ghas = true
				}
			}
			assert o_ghas
			got := wt.current() or {
				assert false
				return
			}
			assert got == o_gval
			valid_obs++
		}
		assert valid_obs == 300
		assert global_advances >= 2
		unsafe {
			o_wm.free()
			o_has.free()
			o_idle.free()
		}
		wt.destroy()
	}
}

// --- AC-46 Differential Oracle (non-commutative modular 2x2 matrices + affine + min/max) ---

const law_mod = u64(1_000_000_007)

struct LawMat2 {
	a00 u64
	a01 u64
	a10 u64
	a11 u64
}

fn law_mat2_mul(l LawMat2, r LawMat2) LawMat2 {
	return LawMat2{
		a00: (l.a00 * r.a00 + l.a01 * r.a10) % law_mod
		a01: (l.a00 * r.a01 + l.a01 * r.a11) % law_mod
		a10: (l.a10 * r.a00 + l.a11 * r.a10) % law_mod
		a11: (l.a10 * r.a01 + l.a11 * r.a11) % law_mod
	}
}

// Affine transform f(x) = (a*x + b) mod law_mod; non-commutative composition (l ⊗ r)(x) = l(r(x)).
struct LawAffine {
	a u64
	b u64
}

fn law_affine_compose(l LawAffine, r LawAffine) LawAffine {
	return LawAffine{
		a: (l.a * r.a) % law_mod
		b: (l.a * r.b + l.b) % law_mod
	}
}

fn law_min_i64(a i64, b i64) i64 {
	return if a <= b { a } else { b }
}

fn law_max_i64(a i64, b i64) i64 {
	return if a >= b { a } else { b }
}

fn test_law_ac46_swag_noncommutative_differential_oracle() {
	mut rng := Prng{
		s: 0x4b46_2026_1215_0046
	}
	caps := [1, 2, 3, 7, 16, 64]!
	for cap in caps {
		// 1. Exact non-commutative 2x2 matrix monoid over Z / law_mod Z
		mut sw_m := new_swag[LawMat2](SwagConfig{ capacity: cap }, law_mat2_mul) or {
			assert false
			return
		}
		mut q_m := []LawMat2{cap: cap + 1}
		for _ in 0 .. 300 {
			op := rng.next() % 10
			if op == 0 {
				sw_m.clear()
				q_m.clear()
			} else if op < 6 {
				// Push
				m := LawMat2{
					a00: (rng.next() % 1000) + 1
					a01: rng.next() % 1000
					a10: rng.next() % 1000
					a11: (rng.next() % 1000) + 1
				}
				if q_m.len >= cap {
					if _ := sw_m.push(m) {
						assert false
					} else {
						code := errors.code_of(err)
						errors.destroy_error(err)
						assert code == err_limit_exceeded
					}
				} else {
					sw_m.push(m) or {
						assert false
						return
					}
					q_m << m
				}
			} else {
				// Pop
				if q_m.len == 0 {
					if _ := sw_m.pop() {
						assert false
					} else {
						code := errors.code_of(err)
						errors.destroy_error(err)
						assert code == err_empty_window
					}
				} else {
					got := sw_m.pop() or {
						assert false
						return
					}
					exp_pop := q_m[0]
					assert got == exp_pop
					for j := 1; j < q_m.len; j++ {
						q_m[j - 1] = q_m[j]
					}
					q_m.pop()
				}
			}
			// Verify exact len/empty/full and left-to-right linear fold oracle!
			assert sw_m.len() == q_m.len
			assert sw_m.is_empty() == (q_m.len == 0)
			assert sw_m.is_full() == (q_m.len == cap)
			if q_m.len == 0 {
				if _ := sw_m.query() {
					assert false
				} else {
					code := errors.code_of(err)
					errors.destroy_error(err)
					assert code == err_empty_window
				}
			} else {
				mut exp_agg := q_m[0]
				for j := 1; j < q_m.len; j++ {
					exp_agg = law_mat2_mul(exp_agg, q_m[j])
				}
				got_agg := sw_m.query() or {
					assert false
					return
				}
				assert got_agg == exp_agg
			}
		}
		unsafe { q_m.free() }
		sw_m.destroy()

		// 2. Non-commutative affine composition + non-invertible min/max
		mut sw_af := new_swag[LawAffine](SwagConfig{ capacity: cap }, law_affine_compose) or {
			assert false
			return
		}
		mut sw_mn := new_swag[i64](SwagConfig{ capacity: cap }, law_min_i64) or {
			sw_af.destroy()
			assert false
			return
		}
		mut sw_mx := new_swag[i64](SwagConfig{ capacity: cap }, law_max_i64) or {
			sw_af.destroy()
			sw_mn.destroy()
			assert false
			return
		}
		mut q_af := []LawAffine{cap: cap + 1}
		mut q_i := []i64{cap: cap + 1}
		for _ in 0 .. 180 {
			if q_i.len == cap {
				_ = sw_af.pop() or {
					assert false
					return
				}
				_ = sw_mn.pop() or {
					assert false
					return
				}
				_ = sw_mx.pop() or {
					assert false
					return
				}
				for j := 1; j < q_i.len; j++ {
					q_af[j - 1] = q_af[j]
					q_i[j - 1] = q_i[j]
				}
				q_af.pop()
				q_i.pop()
			}
			af := LawAffine{
				a: (rng.next() % 500) + 1
				b: rng.next() % 500
			}
			iv := i64(rng.next() % 100_000) - 50_000
			sw_af.push(af) or {
				assert false
				return
			}
			sw_mn.push(iv) or {
				assert false
				return
			}
			sw_mx.push(iv) or {
				assert false
				return
			}
			q_af << af
			q_i << iv

			mut exp_af := q_af[0]
			mut exp_mn := q_i[0]
			mut exp_mx := q_i[0]
			for j := 1; j < q_i.len; j++ {
				exp_af = law_affine_compose(exp_af, q_af[j])
				exp_mn = law_min_i64(exp_mn, q_i[j])
				exp_mx = law_max_i64(exp_mx, q_i[j])
			}
			assert (sw_af.query() or { LawAffine{} }) == exp_af
			assert (sw_mn.query() or { 0 }) == exp_mn
			assert (sw_mx.query() or { 0 }) == exp_mx
		}
		unsafe {
			q_af.free()
			q_i.free()
		}
		sw_af.destroy()
		sw_mn.destroy()
		sw_mx.destroy()
	}
}

struct CountedMin {
	val     i64
	counter &u64 = unsafe { nil }
}

fn counted_min_combine(l CountedMin, r CountedMin) CountedMin {
	if l.counter != unsafe { nil } {
		unsafe {
			*l.counter = *l.counter + 1
		}
	}
	return if l.val <= r.val { l } else { r }
}

fn test_law_ac46_swag_amortized_combine_bound() {
	mut rng := Prng{
		s: 0x4b46_2026_1215_9999
	}
	widths := [1, 2, 7, 64]!
	step_counts := [5, 2000]!
	for w in widths {
		for steps in step_counts {
			mut total_combines := u64(0)
			mut sw := new_swag[CountedMin](SwagConfig{ capacity: w }, counted_min_combine) or {
				assert false
				return
			}
			// Charge initial fill + sliding cycles together (exact amortized bound from empty).
			for _ in 0 .. w {
				sw.push(CountedMin{
					val:     i64(rng.next() % 100_000)
					counter: &total_combines
				}) or {
					sw.destroy()
					assert false
					return
				}
			}
			after_fill := total_combines
			for _ in 0 .. steps {
				_ = sw.pop() or {
					sw.destroy()
					assert false
					return
				}
				sw.push(CountedMin{
					val:     i64(rng.next() % 100_000)
					counter: &total_combines
				}) or {
					sw.destroy()
					assert false
					return
				}
				_ = sw.query() or {
					sw.destroy()
					assert false
					return
				}
			}
			// From empty: each pushed element contributes at most 1 push combine + 1 transfer combine,
			// and each query contributes at most 1 combine -> total <= 2*(w + steps) + steps.
			assert total_combines <= u64(2 * w + 3 * steps)
			// Over the post-fill suffix alone: at most w transfer combines from the pre-filled back stack
			// plus 3 combines per sliding cycle -> <= w + 3 * steps.
			assert (total_combines - after_fill) <= u64(w + 3 * steps)
			sw.destroy()
		}
	}
}

// --- AC-47 Differential Oracle (DabaLite[T] vs Swag[T] + linear fold + worst-case combine bound) ---

fn test_law_ac47_daba_lite_oracle_and_worst_case_combine_bounds() {
	mut rng := Prng{
		s: 0x4b47_2026_1216_0047
	}
	caps := [1, 2, 3, 4, 5, 7, 16, 64]!
	for cap in caps {
		mut dl := new_daba_lite[LawMat2](DabaLiteConfig{ capacity: cap }, law_mat2_mul) or {
			assert false
			return
		}
		mut sw := new_swag[LawMat2](SwagConfig{ capacity: cap }, law_mat2_mul) or {
			dl.destroy()
			assert false
			return
		}
		mut q := []LawMat2{cap: cap + 1}
		for _ in 0 .. 400 {
			op := rng.next() % 12
			if op == 0 {
				dl.clear()
				sw.clear()
				q.clear()
			} else if op < 7 {
				m := LawMat2{
					a00: (rng.next() % 1000) + 1
					a01: rng.next() % 1000
					a10: rng.next() % 1000
					a11: (rng.next() % 1000) + 1
				}
				if q.len >= cap {
					if _ := dl.push(m) {
						assert false
					} else {
						code := errors.code_of(err)
						errors.destroy_error(err)
						assert code == err_limit_exceeded
					}
				} else {
					dl.push(m) or {
						assert false
						return
					}
					sw.push(m) or {
						assert false
						return
					}
					q << m
				}
			} else {
				if q.len == 0 {
					if _ := dl.pop() {
						assert false
					} else {
						code := errors.code_of(err)
						errors.destroy_error(err)
						assert code == err_empty_window
					}
				} else {
					gd := dl.pop() or {
						assert false
						return
					}
					gs := sw.pop() or {
						assert false
						return
					}
					assert gd == gs && gd == q[0]
					for j := 1; j < q.len; j++ {
						q[j - 1] = q[j]
					}
					q.pop()
				}
			}
			assert dl.is_valid()
			assert dl.len() == q.len && dl.len() == sw.len()
			assert dl.is_empty() == (q.len == 0)
			assert dl.is_full() == (q.len == cap)
			if q.len > 0 {
				mut exp := q[0]
				for j := 1; j < q.len; j++ {
					exp = law_mat2_mul(exp, q[j])
				}
				qd := dl.query() or {
					assert false
					return
				}
				qs := sw.query() or {
					assert false
					return
				}
				assert qd == exp && qd == qs
			}
		}
		unsafe { q.free() }
		sw.destroy()
		dl.destroy()
	}

	// Deterministic worst-case combine bound per SINGLE op across W = 1, 2, 7, 64, 512:
	// push <= 2 combines, pop <= 1 combine, query <= 2 combines on EVERY single operation!
	widths := [1, 2, 7, 64, 512]!
	for w in widths {
		mut total_combines := u64(0)
		mut dl := new_daba_lite[CountedMin](DabaLiteConfig{ capacity: w }, counted_min_combine) or {
			assert false
			return
		}
		for _ in 0 .. w {
			c0 := total_combines
			dl.push(CountedMin{
				val:     i64(rng.next() % 100_000)
				counter: &total_combines
			}) or {
				dl.destroy()
				assert false
				return
			}
			assert (total_combines - c0) <= 2
			assert dl.is_valid()
		}
		for _ in 0 .. w * 3 + 25 {
			c0 := total_combines
			_ = dl.pop() or {
				dl.destroy()
				assert false
				return
			}
			c1 := total_combines
			assert (c1 - c0) <= 1
			dl.push(CountedMin{
				val:     i64(rng.next() % 100_000)
				counter: &total_combines
			}) or {
				dl.destroy()
				assert false
				return
			}
			c2 := total_combines
			assert (c2 - c1) <= 2
			_ = dl.query() or {
				dl.destroy()
				assert false
				return
			}
			c3 := total_combines
			assert (c3 - c2) <= 2
		}
		dl.destroy()
	}
}

// --- AC-48 Differential Oracle & Full B+-Tree/Spine Invariant Verifier for Fiba[T] ---

struct FibaOracleItem {
	ts  i64
	seq u64
	val LawMat2
}

fn fiba_oracle_insert(mut arr []FibaOracleItem, item FibaOracleItem) {
	arr << item
	mut i := arr.len - 1
	for i > 0 {
		prev := arr[i - 1]
		if prev.ts > item.ts || (prev.ts == item.ts && prev.seq > item.seq) {
			arr[i] = prev
			i--
		} else {
			break
		}
	}
	arr[i] = item
}

fn fiba_oracle_delete_at(mut arr []FibaOracleItem, idx int) {
	for i := idx; i + 1 < arr.len; i++ {
		arr[i] = arr[i + 1]
	}
	arr.pop()
}

fn (f &Fiba[LawMat2]) verify_subtree_invariants(u i32, lvl int, expected_parent i32, expected_slot int, mut collected []FibaOracleItem) LawMat2 {
	if lvl == 0 {
		n := f.l_n(u)
		assert f.l_parent(u) == expected_parent
		if expected_parent >= 0 {
			assert f.l_pslot(u) == expected_slot
			assert n >= fiba_min_keys && n <= fiba_max_keys
		} else {
			assert n >= 1 && n <= fiba_max_keys
		}
		mut acc := f.l_val(u, 0)
		collected << FibaOracleItem{
			ts:  f.l_ts(u, 0)
			seq: f.l_seq(u, 0)
			val: f.l_val(u, 0)
		}
		for i := 1; i < n; i++ {
			assert fiba_key_less(f.l_ts(u, i - 1), f.l_seq(u, i - 1), f.l_ts(u, i), f.l_seq(u,
				i))
			v := f.l_val(u, i)
			acc = law_mat2_mul(acc, v)
			collected << FibaOracleItem{
				ts:  f.l_ts(u, i)
				seq: f.l_seq(u, i)
				val: v
			}
		}
		assert f.l_agg(u) == acc
		return acc
	}
	m := f.i_n(u)
	assert f.i_parent(u) == expected_parent
	if expected_parent >= 0 {
		assert f.i_pslot(u) == expected_slot
		assert m >= fiba_min_keys && m <= fiba_max_keys
	} else {
		assert m >= 2 && m <= fiba_max_keys
	}
	child_lvl := lvl - 1
	mut child_aggs := []LawMat2{len: m, cap: m}
	defer {
		unsafe { child_aggs.free() }
	}
	sub_start := collected.len
	for j := 0; j < m; j++ {
		c := f.i_child(u, j)
		c_start := collected.len
		child_aggs[j] = f.verify_subtree_invariants(c, child_lvl, u, j, mut collected)
		if j > 0 {
			assert f.i_sep_ts(u, j) == f.child_min_ts(c, child_lvl)
			assert f.i_sep_seq(u, j) == f.child_min_seq(c, child_lvl)
			assert f.i_sep_ts(u, j) == collected[c_start].ts
			assert f.i_sep_seq(u, j) == collected[c_start].seq
		}
	}
	// Verify cached extrema for all non-exempt nodes (only right-spine nodes defer max_ts,
	// and only left-spine/root nodes defer sep_ts[0]).
	if lvl < f.height && u != f.ls_id(lvl) {
		assert f.i_sep_ts(u, 0) == collected[sub_start].ts
		assert f.i_sep_seq(u, 0) == collected[sub_start].seq
	}
	if lvl < f.height && u != f.rs_id(lvl) {
		assert f.i_max_ts(u) == collected[collected.len - 1].ts
		assert f.i_max_seq(u) == collected[collected.len - 1].seq
	}
	mut full_acc := child_aggs[0]
	for j := 1; j < m; j++ {
		full_acc = law_mat2_mul(full_acc, child_aggs[j])
	}
	if lvl == f.height {
		if m >= 3 {
			assert f.has_root_mid
			mut mid_acc := child_aggs[1]
			for j := 2; j < m - 1; j++ {
				mid_acc = law_mat2_mul(mid_acc, child_aggs[j])
			}
			assert f.root_mid == mid_acc
		} else {
			assert !f.has_root_mid
		}
	} else if u == f.ls_id(lvl) {
		mut side := child_aggs[1]
		for j := 2; j < m; j++ {
			side = law_mat2_mul(side, child_aggs[j])
		}
		assert f.i_agg(u) == side
	} else if u == f.rs_id(lvl) {
		mut side := child_aggs[0]
		for j := 1; j < m - 1; j++ {
			side = law_mat2_mul(side, child_aggs[j])
		}
		assert f.i_agg(u) == side
	} else {
		assert f.i_agg(u) == full_acc
	}
	return full_acc
}

fn (f &Fiba[LawMat2]) verify_all_invariants(oracle []FibaOracleItem) {
	assert f.is_valid()
	assert f.len() == oracle.len
	if oracle.len == 0 {
		assert f.root_id == -1 && f.height == 0
		return
	}
	// Verify left_spine and right_spine match root-to-edge paths
	if f.height == 0 {
		assert f.ls_id(0) == f.root_id && f.rs_id(0) == f.root_id
	} else {
		mut cl := f.root_id
		mut cr := f.root_id
		for lvl := f.height; lvl >= 1; lvl-- {
			assert f.ls_id(lvl) == cl && f.rs_id(lvl) == cr
			cl = f.i_child(cl, 0)
			cr = f.i_child(cr, f.i_n(cr) - 1)
		}
		assert f.ls_id(0) == cl && f.rs_id(0) == cr
	}
	mut collected := []FibaOracleItem{cap: oracle.len + 1}
	defer {
		unsafe { collected.free() }
	}
	full_agg := f.verify_subtree_invariants(f.root_id, f.height, -1, 0, mut collected)
	assert collected.len == oracle.len
	for i := 0; i < oracle.len; i++ {
		assert collected[i].ts == oracle[i].ts
		assert collected[i].val == oracle[i].val
	}
	got_q := f.query() or {
		assert false
		return
	}
	assert got_q == full_agg
}

fn test_law_ac48_fiba_ooo_differential_oracle_and_structural_invariants() {
	mut rng := Prng{
		s: 0x4b48_2026_1216_0048
	}
	// Test 0%, 5%, 20%, and 50% OOO streams including deep height >= 3 splits,
	// duplicate timestamps, evict_before, evict_timestamp, query_range, and full drain/refill!
	ooo_rates := [0, 5, 20, 50]!
	for rate in ooo_rates {
		cap := 450
		mut fb := new_fiba[LawMat2](FibaConfig{ capacity: cap }, law_mat2_mul) or {
			assert false
			return
		}
		mut oracle := []FibaOracleItem{cap: cap + 8}
		mut seq := u64(1)
		mut base_ts := i64(50_000)

		// Phase 1: grow to multi-level height >= 2 (~420 entries) with OOO + duplicate timestamps
		for step := 0; step < 650; step++ {
			op := rng.next() % 10
			if oracle.len < 420 && (op < 7 || oracle.len < 30) {
				base_ts += 10
				mut ts := base_ts
				if rate > 0 && int(rng.next() % 100) < rate {
					ts = base_ts - i64((rng.next() % 300) * 10)
				} else if (rng.next() % 9) == 0 && oracle.len > 0 {
					// Deliberate duplicate timestamp
					ts = oracle[int(rng.next() % u64(oracle.len))].ts
				}
				m := LawMat2{
					a00: (rng.next() % 97) + 1
					a01: rng.next() % 97
					a10: rng.next() % 97
					a11: (rng.next() % 97) + 1
				}
				fb.insert(ts, m) or {
					assert false
					return
				}
				fiba_oracle_insert(mut oracle, FibaOracleItem{ ts: ts, seq: seq, val: m })
				seq++
			} else if op == 7 && oracle.len > 0 {
				// pop_oldest
				e := fb.pop_oldest() or {
					assert false
					return
				}
				assert e.ts_ns == oracle[0].ts && e.value == oracle[0].val
				fiba_oracle_delete_at(mut oracle, 0)
			} else if op == 8 && oracle.len > 0 {
				// evict_timestamp on an existing timestamp (may have duplicates -> must remove earliest)
				pick := int(rng.next() % u64(oracle.len))
				target_ts := oracle[pick].ts
				mut first_idx := 0
				for first_idx < oracle.len && oracle[first_idx].ts != target_ts {
					first_idx++
				}
				e := fb.evict_timestamp(target_ts) or {
					assert false
					return
				}
				assert e.ts_ns == target_ts && e.value == oracle[first_idx].val
				fiba_oracle_delete_at(mut oracle, first_idx)
			} else if oracle.len > 10 {
				// evict_before small prefix
				cut_idx := int(rng.next() % 5) + 1
				cutoff := oracle[cut_idx].ts
				ev := fb.evict_before(cutoff) or {
					assert false
					return
				}
				mut exp_ev := 0
				for oracle.len > 0 && oracle[0].ts < cutoff {
					fiba_oracle_delete_at(mut oracle, 0)
					exp_ev++
				}
				assert ev == exp_ev
			}

			// Verify query() parity every step, full structural invariants periodically, and query_range
			if oracle.len > 0 {
				mut exp_q := oracle[0].val
				for j := 1; j < oracle.len; j++ {
					exp_q = law_mat2_mul(exp_q, oracle[j].val)
				}
				got_q := fb.query() or {
					assert false
					return
				}
				assert got_q == exp_q
			}
			if step % 37 == 0 {
				fb.verify_all_invariants(oracle)
				if oracle.len >= 4 {
					lo_i := int(rng.next() % u64(oracle.len / 2))
					hi_i := lo_i + 1 + int(rng.next() % u64(oracle.len - lo_i - 1))
					s_ts := oracle[lo_i].ts
					e_ts := oracle[hi_i].ts + 1
					mut has_r := false
					mut exp_r := LawMat2{}
					for it in oracle {
						if it.ts >= s_ts && it.ts < e_ts {
							exp_r = if has_r { law_mat2_mul(exp_r, it.val) } else { it.val }
							has_r = true
						}
					}
					if has_r {
						got_r := fb.query_range(s_ts, e_ts) or {
							assert false
							return
						}
						assert got_r == exp_r
					}
				}
			}
		}
		fb.verify_all_invariants(oracle)
		// Confirm multi-level height was genuinely exercised (>= 2 levels on 400+ items)
		assert fb.height >= 2

		// Phase 2: drain completely back down to empty using mixed oldest, newest, and random timestamp evictions
		for oracle.len > 0 {
			mode := rng.next() % 3
			if mode == 0 {
				e := fb.pop_oldest() or {
					assert false
					return
				}
				assert e.ts_ns == oracle[0].ts && e.value == oracle[0].val
				fiba_oracle_delete_at(mut oracle, 0)
			} else if mode == 1 {
				// Evict newest timestamp (exercises right-spine steals/merges!)
				target_ts := oracle[oracle.len - 1].ts
				mut first_idx := 0
				for first_idx < oracle.len && oracle[first_idx].ts != target_ts {
					first_idx++
				}
				e := fb.evict_timestamp(target_ts) or {
					assert false
					return
				}
				assert e.ts_ns == target_ts && e.value == oracle[first_idx].val
				fiba_oracle_delete_at(mut oracle, first_idx)
			} else {
				pick := int(rng.next() % u64(oracle.len))
				target_ts := oracle[pick].ts
				mut first_idx := 0
				for first_idx < oracle.len && oracle[first_idx].ts != target_ts {
					first_idx++
				}
				e := fb.evict_timestamp(target_ts) or {
					assert false
					return
				}
				assert e.ts_ns == target_ts && e.value == oracle[first_idx].val
				fiba_oracle_delete_at(mut oracle, first_idx)
			}
			if oracle.len % 41 == 0 {
				fb.verify_all_invariants(oracle)
			}
		}
		fb.verify_all_invariants(oracle)

		// Phase 3: refill after full drain to verify free-list node reuse
		for i := 0; i < 64; i++ {
			m := LawMat2{
				a00: u64(i + 1)
				a01: 1
				a10: 2
				a11: 3
			}
			ts := i64(1000 + (63 - i) * 5)
			fb.insert(ts, m) or {
				assert false
				return
			}
			fiba_oracle_insert(mut oracle, FibaOracleItem{ ts: ts, seq: seq, val: m })
			seq++
		}
		fb.verify_all_invariants(oracle)

		unsafe { oracle.free() }
		fb.destroy()
	}
}

fn test_law_hardening_fiba_height_3_duplicates_reverse_and_daba_lite_stress() {
	mut rng := Prng{
		s: 0x4b48_2026_1216_3333
	}
	// 1. Fiba height >= 3 pure reverse (left-spine splits) + pure newest eviction (right-spine merges)
	rev_cap := 1000
	mut fb_rev := new_fiba[LawMat2](FibaConfig{ capacity: rev_cap }, law_mat2_mul) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut or_rev := []FibaOracleItem{cap: rev_cap + 4}
	mut seq := u64(1)
	for i := 0; i < 950; i++ {
		ts := i64(50_000 - i)
		m := LawMat2{
			a00: (rng.next() % 71) + 1
			a01: rng.next() % 71
			a10: rng.next() % 71
			a11: (rng.next() % 71) + 1
		}
		fb_rev.insert(ts, m) or {
			errors.destroy_error(err)
			fb_rev.destroy()
			unsafe { or_rev.free() }
			assert false
			return
		}
		fiba_oracle_insert(mut or_rev, FibaOracleItem{ ts: ts, seq: seq, val: m })
		seq++
		if i % 150 == 0 {
			fb_rev.verify_all_invariants(or_rev)
		}
	}
	assert fb_rev.height >= 3
	fb_rev.verify_all_invariants(or_rev)
	for or_rev.len > 0 {
		t := or_rev[or_rev.len - 1].ts
		e := fb_rev.evict_timestamp(t) or {
			errors.destroy_error(err)
			fb_rev.destroy()
			unsafe { or_rev.free() }
			assert false
			return
		}
		assert e.ts_ns == t && e.value == or_rev[or_rev.len - 1].val
		fiba_oracle_delete_at(mut or_rev, or_rev.len - 1)
		if or_rev.len % 150 == 0 {
			fb_rev.verify_all_invariants(or_rev)
		}
	}
	fb_rev.verify_all_invariants(or_rev)
	unsafe { or_rev.free() }
	fb_rev.destroy()

	// 2. Fiba height >= 3 pure in-order + missing evict_timestamp + bulk evict_before + all-duplicate FIFO
	in_cap := 1000
	mut fb_in := new_fiba[LawMat2](FibaConfig{ capacity: in_cap }, law_mat2_mul) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut or_in := []FibaOracleItem{cap: in_cap + 4}
	for i := 0; i < 950; i++ {
		ts := if i < 200 {
			i64(42)
		} else if i == 200 {
			min_i64
		} else if i == 949 {
			max_i64
		} else {
			i64(i * 10)
		}
		m := LawMat2{
			a00: (rng.next() % 53) + 1
			a01: rng.next() % 53
			a10: rng.next() % 53
			a11: (rng.next() % 53) + 1
		}
		fb_in.insert(ts, m) or {
			errors.destroy_error(err)
			fb_in.destroy()
			unsafe { or_in.free() }
			assert false
			return
		}
		fiba_oracle_insert(mut or_in, FibaOracleItem{ ts: ts, seq: seq, val: m })
		seq++
	}
	assert fb_in.height >= 3
	fb_in.verify_all_invariants(or_in)
	// Missing timestamp at leaf gap must fail closed leaving invariants untouched
	if _ := fb_in.evict_timestamp(3505) {
		fb_in.destroy()
		unsafe { or_in.free() }
		assert false
		return
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_input
	}
	// Evict all 200 duplicate ts=42 entries in strict insertion order
	for _ in 0 .. 200 {
		mut first_idx := 0
		for first_idx < or_in.len && or_in[first_idx].ts != 42 {
			first_idx++
		}
		e := fb_in.evict_timestamp(42) or {
			errors.destroy_error(err)
			fb_in.destroy()
			unsafe { or_in.free() }
			assert false
			return
		}
		assert e.ts_ns == 42 && e.value == or_in[first_idx].val
		fiba_oracle_delete_at(mut or_in, first_idx)
	}
	fb_in.verify_all_invariants(or_in)
	// Bulk evict_before collapsing height down and draining remaining via pop_oldest
	ev_cnt := fb_in.evict_before(6000) or {
		errors.destroy_error(err)
		fb_in.destroy()
		unsafe { or_in.free() }
		assert false
		return
	}
	mut exp_ev := 0
	for or_in.len > 0 && or_in[0].ts < 6000 {
		fiba_oracle_delete_at(mut or_in, 0)
		exp_ev++
	}
	assert ev_cnt == exp_ev
	fb_in.verify_all_invariants(or_in)
	for or_in.len > 0 {
		e := fb_in.pop_oldest() or {
			errors.destroy_error(err)
			fb_in.destroy()
			unsafe { or_in.free() }
			assert false
			return
		}
		assert e.ts_ns == or_in[0].ts && e.value == or_in[0].val
		fiba_oracle_delete_at(mut or_in, 0)
	}
	fb_in.verify_all_invariants(or_in)
	unsafe { or_in.free() }
	fb_in.destroy()

	// 3. DabaLite ring-cursor wraparound stress across power-of-2 +/- 1 capacities
	d_caps := [1, 2, 3, 4, 5, 8, 15, 16, 17, 31, 32, 33]!
	for dcap in d_caps {
		mut dl := new_daba_lite[LawMat2](DabaLiteConfig{ capacity: dcap }, law_mat2_mul) or {
			errors.destroy_error(err)
			assert false
			return
		}
		mut dq := []LawMat2{cap: dcap + 1}
		for step := 0; step < 600; step++ {
			r := rng.next() % 100
			if r < 2 {
				dl.clear()
				dq.clear()
			} else if (r < 56 && dq.len < dcap) || dq.len == 0 {
				m := LawMat2{
					a00: (rng.next() % 1000) + 1
					a01: rng.next() % 1000
					a10: rng.next() % 1000
					a11: (rng.next() % 1000) + 1
				}
				dl.push(m) or {
					errors.destroy_error(err)
					dl.destroy()
					unsafe { dq.free() }
					assert false
					return
				}
				dq << m
			} else {
				got := dl.pop() or {
					errors.destroy_error(err)
					dl.destroy()
					unsafe { dq.free() }
					assert false
					return
				}
				assert got == dq[0]
				for j := 1; j < dq.len; j++ {
					dq[j - 1] = dq[j]
				}
				dq.pop()
			}
			assert dl.is_valid()
			assert dl.len() == dq.len
			if dq.len > 0 && (step % 4 == 0) {
				mut exp := dq[0]
				for j := 1; j < dq.len; j++ {
					exp = law_mat2_mul(exp, dq[j])
				}
				got_q := dl.query() or {
					errors.destroy_error(err)
					dl.destroy()
					unsafe { dq.free() }
					assert false
					return
				}
				assert got_q == exp
			}
		}
		unsafe { dq.free() }
		dl.destroy()
	}
}
