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
