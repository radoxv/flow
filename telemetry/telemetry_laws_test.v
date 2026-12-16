module telemetry

import base.clock
import base.context as bctx
import base.errors
import flow.window
import kernels.units
import math
import time

struct LcgRng {
mut:
	state u64
}

fn (mut r LcgRng) next_u32() u32 {
	r.state = r.state * u64(6364136223846793005) + u64(1442695040888963407)
	return u32(r.state >> 32)
}

fn (mut r LcgRng) next_int(n int) int {
	return int(r.next_u32() % u32(n))
}

fn law_ts(sec i64, src clock.TimeSource) clock.Timestamp {
	return clock.new_timestamp(sec, 0, 0, .utc_z, 0, src) or {
		errors.destroy_error(err)
		panic('bad law ts')
	}
}

fn test_law_dimensional_conversion_and_batch_soa_vs_aos() {
	seed := u64(0x5eed1001)
	mut rng := LcgRng{
		state: seed
	}

	temp_units := [units.unit_celsius(), units.unit_kelvin(), units.unit_fahrenheit()]
	len_units := [units.unit_meter(), units.unit_kilometer(), units.unit_millimeter()]
	time_units := [units.unit_second(), units.unit_millisecond()]
	info_units := [units.unit_byte(), units.unit_kib()]
	quals := [SampleQuality.good, .uncertain, .bad]
	policies := [QualityPolicy.accept_all, .good_and_uncertain, .good_only]
	defer {
		unsafe {
			temp_units.free()
			len_units.free()
			time_units.free()
			info_units.free()
			quals.free()
			policies.free()
		}
	}

	// Round-trip conversion laws across 4 dimension families
	for i := 0; i < 60; i++ {
		val := f64(rng.next_int(200) - 50) + 0.25
		u0 := temp_units[rng.next_int(temp_units.len)]
		u1 := temp_units[rng.next_int(temp_units.len)]
		q0 := units.new_quantity(val, u0)!
		s0 := new_sample(u64(i + 1), u32(i % 4), u64(i), law_ts(i64(100 + i), .manual),
			q0, quals[rng.next_int(3)])!
		s1 := s0.convert(u1)!
		s2 := s1.convert(u0)!
		assert math.abs(s2.quantity.value() - val) < 1e-6

		// Wrong dimension rejected
		if _ := s0.convert(len_units[0]) {
			assert false
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			assert code == err_dimension_mismatch
		}
	}

	// Linear round-trip for length, time, info
	for i := 0; i < 4; i++ {
		u_a := if i == 0 {
			len_units[0]
		} else if i == 1 {
			len_units[1]
		} else if i == 2 {
			time_units[0]
		} else {
			info_units[0]
		}
		u_b := if i == 0 {
			len_units[1]
		} else if i == 1 {
			len_units[2]
		} else if i == 2 {
			time_units[1]
		} else {
			info_units[1]
		}
		q0 := units.new_quantity(42.5, u_a)!
		s0 := new_sample(7, 1, 1, law_ts(10, .manual), q0, .good)!
		s1 := s0.convert(u_b)!
		s2 := s1.convert(u_a)!
		assert math.abs(s2.quantity.value() - 42.5) < 1e-9
	}

	// SampleBatch SoA vs independent AoS []Sample oracle
	for pol in policies {
		mut aos := []Sample{cap: 32}
		defer {
			unsafe { aos.free() }
		}
		mut batch := new_sample_batch(SampleBatchConfig{
			capacity:       32
			canonical_unit: units.unit_celsius()
			quality_policy: pol
		})!
		defer {
			batch.destroy()
		}
		mut filtered_oracle := u64(0)
		for i := 0; i < 32; i++ {
			u_src := temp_units[rng.next_int(temp_units.len)]
			q_src := quals[rng.next_int(quals.len)]
			val := f64(rng.next_int(100))
			s := new_sample(u64(1 + rng.next_int(5)), u32(rng.next_int(3)), u64(i + 1),
				law_ts(i64(1000 + i), .manual), units.new_quantity(val, u_src)!, q_src)!
			st := batch.push(s)!
			admitted := match pol {
				.accept_all { true }
				.good_and_uncertain { q_src == .good || q_src == .uncertain }
				.good_only { q_src == .good }
				.unset { false }
			}
			if admitted {
				assert st == .accepted
				aos << s.convert(units.unit_celsius())!
			} else {
				assert st == .filtered_quality
				filtered_oracle++
			}
		}
		assert batch.len() == aos.len
		assert batch.filtered_quality_count() == filtered_oracle
		vv := batch.values_view()!
		for idx := 0; idx < aos.len; idx++ {
			got := batch.at(idx)!
			assert got.sensor_id == aos[idx].sensor_id
			assert got.channel_id == aos[idx].channel_id
			assert got.seq == aos[idx].seq
			assert math.abs(vv.at(idx)! - aos[idx].quantity.value()) < 1e-9
		}
	}
}

fn test_law_spool_loss_policy_conservation_and_bounded_ring_oracle() {
	seed := u64(0x5eed2002)
	mut rng := LcgRng{
		state: seed
	}
	caps := [1, 2, 8]
	losses := [LossPolicy.fail_fast, .drop_newest, .drop_oldest]
	sources := [clock.TimeSource.system_utc, .system_local, .manual]
	temp_units := [units.unit_celsius(), units.unit_kelvin()]
	quals := [SampleQuality.good, .uncertain, .bad]
	defer {
		unsafe {
			caps.free()
			losses.free()
			sources.free()
			temp_units.free()
			quals.free()
		}
	}

	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	for cap_val in caps {
		min_b := min_spool_bytes(cap_val)!
		for lp in losses {
			cfg := SpoolConfig{
				max_samples:     cap_val
				max_total_bytes: min_b
				canonical_unit:  units.unit_celsius()
				quality_policy:  .good_and_uncertain
				loss_policy:     lp
				durability:      .memory_only
				recovery:        .strict_fail
			}
			mut sp := open_spool_memory(cfg)!
			defer {
				sp.destroy()
			}
			mut ring := []Sample{cap: 64}
			defer {
				unsafe { ring.free() }
			}
			mut ring_head := 0

			for step := 0; step < 24; step++ {
				u_src := temp_units[rng.next_int(2)]
				q_src := quals[rng.next_int(3)]
				src_t := sources[rng.next_int(3)]
				val := f64(rng.next_int(100))
				s := new_sample(u64(1 + rng.next_int(4)), u32(rng.next_int(2)), u64(step + 1),
					law_ts(i64(500 + step), src_t), units.new_quantity(val, u_src)!,
					q_src)!

				if q_src == .bad {
					m := sp.append(s)!
					assert m.status == .filtered_quality
				} else if ring.len - ring_head < cap_val {
					m := sp.append(s)!
					assert m.status == .appended
					ring << s.convert(units.unit_celsius())!
				} else {
					match lp {
						.fail_fast {
							if _ := sp.append(s) {
								assert false
							} else {
								code := errors.code_of(err)
								errors.destroy_error(err)
								assert code == err_full
							}
						}
						.drop_newest {
							m := sp.append(s)!
							assert m.status == .dropped_newest
						}
						.drop_oldest {
							m := sp.append(s)!
							assert m.status == .dropped_oldest
							ring_head++
							ring << s.convert(units.unit_celsius())!
						}
						.unset {}
					}
				}

				st := sp.stats()
				assert st.offered == st.appended + st.filtered_quality + st.dropped_newest + st.rejected_full
				assert st.appended == st.retained + st.acked_compacted + st.dropped_oldest
				assert st.retained == u64(ring.len - ring_head)
			}

			// Verify surviving samples match plain []Sample oracle including TimeSource
			mut cur := sp.replay_unacked()!
			defer {
				cur.destroy()
			}
			mut idx := ring_head
			for {
				item, has := cur.next(&bg, mut sp)!
				if !has {
					break
				}
				exp := ring[idx]
				assert item.sample.sensor_id == exp.sensor_id
				assert item.sample.channel_id == exp.channel_id
				assert item.sample.seq == exp.seq
				assert item.sample.ts.source() == exp.ts.source()
				assert item.sample.quality == exp.quality
				assert math.abs(item.sample.quantity.value() - exp.quantity.value()) < 1e-9
				idx++
			}
			assert idx == ring.len
		}
	}
}

struct OracleWinBucket {
	sensor_id  u64
	channel_id u32
	start_ns   i64
	end_ns     i64
mut:
	vals []f64
}

fn test_law_telemetry_window_composite_key_oracle() {
	seed := u64(0x5eed3003)
	mut rng := LcgRng{
		state: seed
	}
	mut tw := new_telemetry_window(TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			size:               10 * time.second
			max_active_windows: 64
		}
	})!
	defer {
		tw.destroy()
	}

	temp_units := [units.unit_celsius(), units.unit_kelvin(), units.unit_fahrenheit()]
	quals := [SampleQuality.good, .uncertain, .bad]
	defer {
		unsafe {
			temp_units.free()
			quals.free()
		}
	}
	mut oracle := []OracleWinBucket{cap: 64}
	defer {
		for mut b in oracle {
			if b.vals.cap > 0 {
				unsafe { b.vals.free() }
			}
		}
		unsafe { oracle.free() }
	}

	for i := 0; i < 40; i++ {
		sid := u64(1 + rng.next_int(3))
		cid := u32(rng.next_int(2))
		sec := i64(rng.next_int(30))
		u_src := temp_units[rng.next_int(3)]
		q_src := quals[rng.next_int(3)]
		val := f64(rng.next_int(50) + 10)
		s := new_sample(sid, cid, u64(i + 1), law_ts(sec, .manual), units.new_quantity(val,
			u_src)!, q_src)!
		st := tw.accept_sample(s)!
		if q_src != .good {
			assert st == .filtered_quality
			continue
		}
		assert st == .accepted
		conv := s.convert(units.unit_celsius())!
		ts_ns := conv.timestamp_ns()!
		sp := window.tumbling_span(ts_ns, 10 * i64(time.second), 0)!
		mut found := -1
		for b_idx := 0; b_idx < oracle.len; b_idx++ {
			if oracle[b_idx].sensor_id == sid && oracle[b_idx].channel_id == cid
				&& oracle[b_idx].start_ns == sp.start_ns {
				found = b_idx
				break
			}
		}
		if found < 0 {
			oracle << OracleWinBucket{
				sensor_id:  sid
				channel_id: cid
				start_ns:   sp.start_ns
				end_ns:     sp.end_ns
				vals:       []f64{cap: 40}
			}
			found = oracle.len - 1
		}
		oracle[found].vals << conv.quantity.value()
	}

	mut wb := tw.flush_all()!
	defer {
		wb.destroy()
	}
	assert wb.len() == oracle.len
	for i := 0; i < wb.len(); i++ {
		res := wb.at(i)!
		mut matched := false
		for b in oracle {
			if b.sensor_id == res.sensor_id && b.channel_id == res.channel_id
				&& b.start_ns == res.span.start_ns && b.end_ns == res.span.end_ns {
				assert res.stats.count() == u64(b.vals.len)
				mut sum := 0.0
				for v in b.vals {
					sum += v
				}
				exp_mean := sum / f64(b.vals.len)
				assert math.abs(res.stats.mean()! - exp_mean) < 1e-6
				matched = true
				break
			}
		}
		assert matched
	}
}

fn test_law_tsmp_full_timestamp_roundtrip() {
	ts_cases := [
		clock.new_timestamp(i64(1700000000), 123456789, 120, .fixed_offset, 9, .system_utc)!,
		clock.new_timestamp(i64(-86400), 987654321, -300, .fixed_offset, 6, .manual)!,
		clock.new_timestamp(i64(0), 1, 0, .utc_z, 3, .system_local)!,
	]
	defer {
		unsafe { ts_cases.free() }
	}
	cfg := SpoolConfig{
		max_samples:     4
		max_total_bytes: min_spool_bytes(4)!
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut sp := open_spool_memory(cfg)!
	defer {
		sp.destroy()
	}
	q := units.new_quantity(22.5, units.unit_celsius())!
	for idx, ts in ts_cases {
		s := new_sample(u64(idx + 1), u32(idx), u64(idx + 10), ts, q, .good)!
		_ = sp.append(s)!
	}
	mut raw := []u8{len: int(sp.size_bytes()), cap: int(sp.size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	_ = sp.copy_raw_bytes_into(mut raw)!
	mut sp2 := open_spool_memory_from_bytes(raw, cfg)!
	defer {
		sp2.destroy()
	}
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut cur := sp2.replay_unacked()!
	defer {
		cur.destroy()
	}
	for idx, expected_ts in ts_cases {
		item, has := cur.next(&bg, mut sp2)!
		assert has
		got_ts := item.sample.ts
		assert got_ts.unix_seconds() == expected_ts.unix_seconds()
		assert got_ts.nanoseconds() == expected_ts.nanoseconds()
		assert got_ts.offset_minutes() == expected_ts.offset_minutes()
		assert got_ts.offset_kind() == expected_ts.offset_kind()
		assert got_ts.frac_digits() == expected_ts.frac_digits()
		assert got_ts.source() == expected_ts.source()
		assert item.sample.timestamp_ns()! == window.timestamp_to_ns(expected_ts)!
		assert item.sample.channel_id == u32(idx)
	}
}

fn test_law_spool_random_ack_compact_oracle() {
	mut rng := LcgRng{
		state: u64(0x98765432)
	}
	cfg := SpoolConfig{
		max_samples:     6
		max_total_bytes: min_spool_bytes(6)!
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut sp := open_spool_memory(cfg)!
	defer {
		sp.destroy()
	}
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut oracle_seqs := []u64{cap: 64}
	mut oracle_jseqs := []u64{cap: 64}
	mut oracle_head := 0
	defer {
		unsafe {
			oracle_seqs.free()
			oracle_jseqs.free()
		}
	}
	mut oracle_acked := u64(0)
	mut next_sample_seq := u64(1)

	for step := 0; step < 60; step++ {
		op := rng.next_int(10)
		live_len := oracle_jseqs.len - oracle_head
		if op < 6 {
			// Append
			s := new_sample(1, 0, next_sample_seq, law_ts(i64(100 + step), .manual),
				units.new_quantity(20.0 + f64(step), units.unit_celsius())!, .good)!
			meta := sp.append(s)!
			if live_len == 6 {
				oracle_head++
			}
			oracle_jseqs << meta.journal_seq
			oracle_seqs << next_sample_seq
			next_sample_seq++
		} else if op < 8 {
			// ack_up_to random retained jseq >= oracle_acked
			if live_len > 0 {
				pick := oracle_jseqs[oracle_head + rng.next_int(live_len)]
				if pick >= oracle_acked {
					sp.ack_up_to(pick)!
					oracle_acked = pick
				}
			}
		} else {
			// compact_acked
			_ = sp.compact_acked()!
			for oracle_head < oracle_jseqs.len && oracle_jseqs[oracle_head] <= oracle_acked {
				oracle_head++
			}
		}
		assert sp.stats().retained == u64(oracle_jseqs.len - oracle_head)
		assert sp.stats().acked_seq == oracle_acked
	}

	mut cur := sp.replay_unacked()!
	defer {
		cur.destroy()
	}
	mut got_seqs := []u64{cap: 8}
	defer {
		unsafe { got_seqs.free() }
	}
	for {
		item, has := cur.next(&bg, mut sp)!
		if !has {
			break
		}
		got_seqs << item.sample.seq
	}
	mut exp_unacked := []u64{cap: 8}
	defer {
		unsafe { exp_unacked.free() }
	}
	for idx := oracle_head; idx < oracle_jseqs.len; idx++ {
		if oracle_jseqs[idx] > oracle_acked {
			exp_unacked << oracle_seqs[idx]
		}
	}
	assert got_seqs == exp_unacked
}

fn test_law_ac49_gorilla_v2_bit_exact_and_seek_oracle() {
	mut rng := LcgRng{
		state: u64(0x4949_2026)
	}
	sizes := [1, 2, 3, 15, 16, 17, 63, 64, 65, 130]!
	intervals := [1, 4, 16, 64]!
	pols := [GorillaFallbackPolicy.auto_raw, .force_gorilla, .force_raw]!

	for n in sizes {
		mut ts := []i64{len: n, cap: n}
		mut vals := []f64{len: n, cap: n}
		mut out_ts := []i64{len: n, cap: n}
		mut out_vals := []f64{len: n, cap: n}
		for regime := 0; regime < 5; regime++ {
			mut cur_t := i64(1_000_000_000)
			for i := 0; i < n; i++ {
				match regime {
					0 {
						// Regular monotonic timestamps + smooth quantized floats
						cur_t += 1_000_000_000
						ts[i] = cur_t
						vals[i] = 20.0 + f64(i % 13) * 0.125
					}
					1 {
						// Monotonic timestamps with long duplicate runs straddling restart boundaries
						if i > 0 && (i % 11) == 0 {
							cur_t += 500_000
						}
						ts[i] = cur_t
						vals[i] = f64(i) * 0.5
					}
					2 {
						// Jittered monotonic timestamps + noisy floats
						cur_t += 1_000_000 + i64(rng.next_int(5000))
						ts[i] = cur_t
						vals[i] = f64(rng.next_int(10000)) * 0.001 - 5.0
					}
					3 {
						// Non-monotonic timestamps + special IEEE-754 bit patterns (-0.0, Inf, NaN)
						ts[i] = if i % 4 == 0 {
							min_i64
						} else if i % 4 == 1 {
							max_i64
						} else {
							i64(rng.next_int(100_000)) - 50_000
						}
						vals[i] = match i % 5 {
							0 { math.f64_from_bits(u64(0x8000_0000_0000_0000)) }
							1 { math.f64_from_bits(u64(0x7ff0_0000_0000_0000)) }
							2 { math.f64_from_bits(u64(0x7ff8_0000_0000_0000) | u64(i + 1)) }
							3 { math.f64_from_bits(u64(0x0000_0000_0000_0001) + u64(i)) }
							else { f64(i) * -1.5 }
						}
					}
					else {
						// Pure random incompressible u64 bits
						r1 := (u64(rng.next_u32()) << 32) | u64(rng.next_u32())
						r2 := (u64(rng.next_u32()) << 32) | u64(rng.next_u32())
						ts[i] = i64(r1)
						vals[i] = math.f64_from_bits(r2)
					}
				}
			}

			for iv in intervals {
				for pol in pols {
					cfg := GorillaConfig{
						restart_interval: iv
						fallback_policy:  pol
					}
					max_b := gorilla_max_encoded_bytes(n, cfg)!
					mut dst := []u8{len: max_b, cap: max_b}
					res := encode_gorilla_block_into(ts, vals, cfg, mut dst)!
					if pol == .auto_raw {
						assert res.bytes_written <= gorilla_raw_block_bytes(n)!
					}
					raw_view := unsafe { dst[0..res.bytes_written] }
					hdr := decode_gorilla_block_into(raw_view, mut out_ts, mut out_vals)!
					assert hdr.count == n
					for i := 0; i < n; i++ {
						assert out_ts[i] == ts[i]
						assert math.f64_bits(out_vals[i]) == math.f64_bits(vals[i])
					}
					// Seek index oracle at midpoint
					mid := n / 2
					got_idx := seek_gorilla_index_into(raw_view, mid, mut out_ts, mut out_vals)!
					assert got_idx == n - mid
					for i := 0; i < got_idx; i++ {
						assert out_ts[i] == ts[mid + i]
						assert math.f64_bits(out_vals[i]) == math.f64_bits(vals[mid + i])
					}
					// Seek timestamp oracle vs independent linear scan
					probe_ts := ts[mid]
					got_t := seek_gorilla_timestamp_into(raw_view, probe_ts, mut out_ts, mut
						out_vals)!
					mut exp_cnt := 0
					for i := 0; i < n; i++ {
						if ts[i] >= probe_ts {
							assert out_ts[exp_cnt] == ts[i]
							assert math.f64_bits(out_vals[exp_cnt]) == math.f64_bits(vals[i])
							exp_cnt++
						}
					}
					assert got_t == exp_cnt
					unsafe { dst.free() }
				}
			}
		}
		unsafe {
			ts.free()
			vals.free()
			out_ts.free()
			out_vals.free()
		}
	}
}

fn test_law_ac49_spool_v2_mixed_v1_replay_and_drop_oldest_oracle() {
	mut rng := LcgRng{
		state: u64(0x4949_5555)
	}
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	bcfg := SpoolBlockConfig{
		max_records:       4
		max_block_samples: 16
		max_block_bytes:   2048
		max_total_bytes:   min_block_spool_bytes(4, 2048)!
		canonical_unit:    units.unit_celsius()
		quality_policy:    .good_only
		loss_policy:       .drop_oldest
		durability:        .memory_only
		recovery:          .strict_fail
		gorilla:           GorillaConfig{
			restart_interval: 8
			fallback_policy:  .auto_raw
		}
	}
	mut sp := open_block_spool_memory(bcfg)!
	defer {
		sp.destroy()
	}

	// Track retained records as flat sequence array + per-record (start, count) offsets
	mut flat_seqs := []u64{cap: 160}
	mut rec_start := []int{cap: 32}
	mut rec_cnt := []int{cap: 32}
	mut rec_head := 0
	defer {
		unsafe {
			flat_seqs.free()
			rec_start.free()
			rec_cnt.free()
		}
	}
	mut next_seq := u64(1)
	for step := 0; step < 16; step++ {
		if step % 3 == 0 {
			// Legacy v1 TSMP append
			s := new_sample(1, 0, next_seq, law_ts(i64(1000 + step * 10), .manual),
				units.new_quantity(20.0 + f64(step), units.unit_celsius())!, .good)!
			_ = sp.append(s)!
			rec_start << flat_seqs.len
			rec_cnt << 1
			flat_seqs << next_seq
			next_seq++
		} else {
			// v2 TSMB Gorilla block append (3..8 samples)
			cnt := 3 + rng.next_int(6)
			mut blk := []Sample{cap: cnt}
			rec_start << flat_seqs.len
			rec_cnt << cnt
			for j := 0; j < cnt; j++ {
				s := new_sample(2, u32(j % 2), next_seq, law_ts(i64(1000 + step * 10 + j),
					.system_utc), units.new_quantity(293.15 + f64(j), units.unit_kelvin())!,
					.good)!
				blk << s
				flat_seqs << next_seq
				next_seq++
			}
			_ = sp.append_block(blk)!
			unsafe { blk.free() }
		}
		if rec_start.len - rec_head > 4 {
			rec_head++
		}
		st_now := sp.stats()
		assert st_now.retained == u64(rec_start.len - rec_head)
		assert st_now.offered == st_now.appended + st_now.filtered_quality + st_now.dropped_newest +
			st_now.rejected_full
		assert st_now.appended == st_now.retained + st_now.acked_compacted + st_now.dropped_oldest
	}

	// Reopen from raw journal bytes and verify exact sample sequence parity across mixed v1 + v2!
	mut raw := []u8{len: int(sp.size_bytes()), cap: int(sp.size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	_ = sp.copy_raw_bytes_into(mut raw)!
	mut sp2 := open_block_spool_memory_from_bytes(raw, bcfg)!
	defer {
		sp2.destroy()
	}
	mut cur := sp2.replay_unacked()!
	defer {
		cur.destroy()
	}
	for r_idx := rec_head; r_idx < rec_start.len; r_idx++ {
		st_off := rec_start[r_idx]
		cnt := rec_cnt[r_idx]
		for k := 0; k < cnt; k++ {
			item, has := cur.next(&bg, mut sp2)!
			assert has && item.sample.seq == flat_seqs[st_off + k]
		}
	}
	_, more := cur.next(&bg, mut sp2)!
	assert !more
}

fn law_recompute_tsgb_crc(mut raw []u8) {
	if raw.len < gorilla_header_bytes {
		return
	}
	write_u32_le(mut raw, 20, u32(0))
	crc := gorilla_compute_crc32c(raw, raw.len)
	write_u32_le(mut raw, 20, crc)
}

fn law_recompute_tsmb_crc(mut raw []u8) {
	if raw.len < spool_block_header_bytes {
		return
	}
	write_u32_le(mut raw, 44, u32(0))
	crc := tsmb_compute_crc32c(raw)
	write_u32_le(mut raw, 44, crc)
}

fn test_law_hardening_untrusted_tsgb_tsmb_randomized_fuzz_and_seek_parity() {
	mut rng := LcgRng{
		state: u64(0xfa22_2026_5151)
	}
	// Seed valid TSGB (gorilla + raw) blocks with multiple restart points
	ts := [i64(1000), 1005, 1010, 1015, 2000, 2000, 2010, 2015, 3000, 3005, 3010, 3015]
	vals := [20.0, 20.5, 20.5, 21.25, 22.0, -0.0, 21.75, 23.5, 24.0, 24.125, 24.25, 24.5]
	defer {
		unsafe {
			ts.free()
			vals.free()
		}
	}
	pols := [GorillaFallbackPolicy.force_gorilla, .force_raw]!
	mut out_ts := []i64{len: 256, cap: 256}
	mut out_vals := []f64{len: 256, cap: 256}
	mut seek_ts := []i64{len: 256, cap: 256}
	mut seek_vals := []f64{len: 256, cap: 256}
	defer {
		unsafe {
			out_ts.free()
			out_vals.free()
			seek_ts.free()
			seek_vals.free()
		}
	}

	for pol in pols {
		mut gblk := encode_gorilla_block(ts, vals, GorillaConfig{
			restart_interval: 4
			fallback_policy:  pol
		})!
		mut seed := []u8{len: gblk.len(), cap: gblk.len()}
		_ = gblk.copy_into(mut seed)!
		gblk.destroy()

		// Every truncated prefix 0 .. seed.len - 1 MUST fail closed with err_corrupt_spool (50211)
		for cut := 0; cut < seed.len; cut++ {
			sub := unsafe { seed[0..cut] }
			if _ := decode_gorilla_block_into(sub, mut out_ts, mut out_vals) {
				unsafe { seed.free() }
				assert false
			} else {
				code := errors.code_of(err)
				errors.destroy_error(err)
				assert code == err_corrupt_spool
			}
		}

		// 200 randomized untrusted-frame mutations (raw bit flips + CRC-recomputed semantic corruption)
		mut m := []u8{len: seed.len, cap: seed.len}
		for iter := 0; iter < 200; iter++ {
			for b_i := 0; b_i < seed.len; b_i++ {
				m[b_i] = seed[b_i]
			}
			flips := 1 + rng.next_int(3)
			for _ in 0 .. flips {
				pos := 4 + rng.next_int(m.len - 4)
				m[pos] ^= u8(1 + rng.next_int(255))
			}
			if (iter % 2) == 0 {
				law_recompute_tsgb_crc(mut m)
			}
			if hdr := decode_gorilla_block_into(m, mut out_ts, mut out_vals) {
				// Any accepted frame MUST have bit-exact parity across seek_index and seek_timestamp!
				assert hdr.count > 0 && hdr.count <= out_ts.len
				mid := hdr.count / 2
				got_idx := seek_gorilla_index_into(m, mid, mut seek_ts, mut seek_vals)!
				assert got_idx == hdr.count - mid
				for k := 0; k < got_idx; k++ {
					assert seek_ts[k] == out_ts[mid + k]
					assert math.f64_bits(seek_vals[k]) == math.f64_bits(out_vals[mid + k])
				}
				probe := out_ts[mid]
				got_t := seek_gorilla_timestamp_into(m, probe, mut seek_ts, mut seek_vals)!
				mut exp_t := 0
				for k := 0; k < hdr.count; k++ {
					if out_ts[k] >= probe {
						assert seek_ts[exp_t] == out_ts[k]
						assert math.f64_bits(seek_vals[exp_t]) == math.f64_bits(out_vals[k])
						exp_t++
					}
				}
				assert got_t == exp_t
			} else {
				code := errors.code_of(err)
				errors.destroy_error(err)
				assert code == err_corrupt_spool || code == err_invalid_input
				// Rejected corrupt frames MUST also be rejected by both seeks (no silent partial accept!)
				if code == err_corrupt_spool {
					if _ := seek_gorilla_index_into(m, 0, mut seek_ts, mut seek_vals) {
						assert false
					} else {
						sc := errors.code_of(err)
						errors.destroy_error(err)
						assert sc == err_corrupt_spool || sc == err_invalid_input
					}
					if _ := seek_gorilla_timestamp_into(m, min_i64, mut seek_ts, mut seek_vals) {
						assert false
					} else {
						sc := errors.code_of(err)
						errors.destroy_error(err)
						assert sc == err_corrupt_spool || sc == err_invalid_input
					}
				}
			}
		}
		unsafe {
			m.free()
			seed.free()
		}
	}

	// Randomized TSMB v2 untrusted-frame fuzzing + every prefix truncation
	mut samps := []Sample{cap: 6}
	defer {
		unsafe { samps.free() }
	}
	for i := 0; i < 6; i++ {
		samps << new_sample(u64(i + 1), u32(i % 2), u64(10 + i), law_ts(i64(1000 + i * 5),
			.manual), units.new_quantity(20.0 + f64(i) * 0.5, units.unit_celsius())!, .good)!
	}
	mut eblk := encode_sample_block_v2(samps, units.unit_celsius(), GorillaConfig{
		restart_interval: 3
		fallback_policy:  .force_gorilla
	})!
	mut tseed := []u8{len: eblk.len(), cap: eblk.len()}
	_ = eblk.copy_into(mut tseed)!
	eblk.destroy()
	defer {
		unsafe { tseed.free() }
	}
	for cut := 0; cut < tseed.len; cut++ {
		sub := unsafe { tseed[0..cut] }
		if mut sb := decode_sample_block(sub, units.unit_celsius()) {
			sb.destroy()
			assert false
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			assert code == err_corrupt_spool
		}
	}
	mut tm := []u8{len: tseed.len, cap: tseed.len}
	defer {
		unsafe { tm.free() }
	}
	for iter := 0; iter < 300; iter++ {
		for b_i := 0; b_i < tseed.len; b_i++ {
			tm[b_i] = tseed[b_i]
		}
		flips := 1 + rng.next_int(3)
		for _ in 0 .. flips {
			pos := 4 + rng.next_int(tm.len - 4)
			tm[pos] ^= u8(1 + rng.next_int(255))
		}
		if (iter % 2) == 0 {
			law_recompute_tsmb_crc(mut tm)
		}
		if mut sb := decode_sample_block(tm, units.unit_celsius()) {
			// Every accepted sample MUST satisfy finite-value and Sample.validate() invariants!
			assert sb.len() > 0
			for k := 0; k < sb.len(); k++ {
				s := sb.at(k)!
				s.validate()!
			}
			sb.destroy()
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			assert code == err_corrupt_spool || code == err_dimension_mismatch
				|| code == err_invalid_config
		}
	}
}
