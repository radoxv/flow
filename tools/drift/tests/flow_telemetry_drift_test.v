module main

import base.clock
import base.context as bctx
import base.errors
import drift_v
import flow.telemetry
import flow.window
import kernels.units
import math
import storage.pages
import time
import x.json2

fn t_when_u64_list(ctx &drift_v.DriftContext, case_id string, key string) ![]u64 {
	raw := ctx.when_any(case_id, key)!
	arr := raw.as_array()
	mut out := []u64{cap: arr.len}
	for item in arr {
		out << u64(item.i64())
	}
	return out
}

fn t_make_ts(sec i64) clock.Timestamp {
	return clock.new_timestamp(sec, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		panic('bad ts')
	}
}

fn t_write_u32_le(mut dst []u8, off int, v u32) {
	dst[off] = u8(v & u32(0xff))
	dst[off + 1] = u8((v >> 8) & u32(0xff))
	dst[off + 2] = u8((v >> 16) & u32(0xff))
	dst[off + 3] = u8((v >> 24) & u32(0xff))
}

fn t_write_u64_le(mut dst []u8, off int, v u64) {
	for i in 0 .. 8 {
		dst[off + i] = u8((v >> u64(i * 8)) & u64(0xff))
	}
}

fn t_crc32c_skip(raw []u8, skip_off int) u32 {
	mut st := pages.crc32c_init()
	a := unsafe { raw[0..skip_off] }
	st = pages.crc32c_update(st, a)
	b := unsafe { raw[skip_off + 4..raw.len] }
	st = pages.crc32c_update(st, b)
	return pages.crc32c_finalize(st)
}

fn t_make_sample(sid u64, cid u32, seq u64, sec i64, val f64, u units.Unit, q telemetry.SampleQuality) telemetry.Sample {
	qv := units.new_quantity(val, u) or {
		errors.destroy_error(err)
		panic('bad quantity')
	}
	return telemetry.new_sample(sid, cid, seq, t_make_ts(sec), qv, q) or {
		errors.destroy_error(err)
		panic('bad sample')
	}
}

fn run_telemetry_case(mut ctx drift_v.DriftContext, case_id string) ! {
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

	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	match op {
		'sample_validate_convert' {
			deg_c := f64(ctx.when_int(case_id, 'int_input')!)
			s := t_make_sample(1, 0, 1, 100, deg_c, units.unit_celsius(), .good)
			s.validate()!
			sk := s.convert(units.unit_kelvin())!
			int_out = i64(math.round(sk.quantity.value() * 100.0))
			_ = s.convert(units.unit_meter()) or {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
				telemetry.Sample{}
			}
			telemetry.Sample{}.validate() or {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'sample_batch_norm_quality' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut b := telemetry.new_sample_batch(telemetry.SampleBatchConfig{
				capacity:       lim
				canonical_unit: units.unit_celsius()
				quality_policy: .good_only
			})!
			defer {
				b.destroy()
			}
			_ = b.push(t_make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
			_ = b.push(t_make_sample(1, 0, 2, 11, 303.15, units.unit_kelvin(), .good))!
			_ = b.push(t_make_sample(1, 0, 3, 12, 99.0, units.unit_celsius(), .bad))!
			int_out = i64(b.len())
			int_sec = i64(b.filtered_quality_count())
			vv := b.values_view()!
			items_out = []json2.Any{cap: b.len()}
			for i := 0; i < b.len(); i++ {
				items_out << json2.Any(i64(math.round(vv.at(i)!)))
			}
		}
		'sample_batch_dim_full' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut b := telemetry.new_sample_batch(telemetry.SampleBatchConfig{
				capacity:       lim
				canonical_unit: units.unit_meter()
				quality_policy: .accept_all
			})!
			defer {
				b.destroy()
			}
			_ = b.push(t_make_sample(1, 0, 1, 10, 1.0, units.unit_second(), .good)) or {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
				telemetry.SamplePushStatus.unset
			}
			_ = b.push(t_make_sample(1, 0, 2, 11, 5.0, units.unit_meter(), .good))!
			_ = b.push(t_make_sample(1, 0, 3, 12, 6.0, units.unit_meter(), .good)) or {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
				telemetry.SamplePushStatus.unset
			}
			int_sec = i64(b.len())
		}
		'sensor_ref_cancel' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut arr := [
				t_make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good),
				t_make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good),
			]
			defer {
				unsafe { arr.free() }
			}
			mut ss := telemetry.new_slice_sensor(arr)
			sref := ss.as_sensor_ref()
			mut b := telemetry.new_sample_batch(telemetry.SampleBatchConfig{
				capacity:       4
				canonical_unit: units.unit_celsius()
				quality_policy: .good_only
			})!
			defer {
				b.destroy()
			}
			rep := sref.read_into_batch(mut bg, mut b, lim)!
			int_out = i64(rep.accepted_count)
			bool_out = rep.reached_eof
			mut cctx, mut cancel := bctx.with_cancel_bounded(mut bg, 4, 4)!
			defer {
				cancel.close()
				cctx.destroy()
			}
			cancel.cancel()
			_, _ = sref.read(mut cctx) or {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
				telemetry.Sample{}, false
			}
		}
		'spool_fail_fast' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			min_b := telemetry.min_spool_bytes(lim)!
			mut sp := telemetry.open_spool_memory(telemetry.SpoolConfig{
				max_samples:     lim
				max_total_bytes: min_b
				canonical_unit:  units.unit_celsius()
				quality_policy:  .good_only
				loss_policy:     .fail_fast
				durability:      .memory_only
				recovery:        .strict_fail
			})!
			defer {
				sp.destroy()
			}
			_ = sp.append(t_make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
			_ = sp.append(t_make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good))!
			_ = sp.append(t_make_sample(1, 0, 3, 12, 22.0, units.unit_celsius(), .good)) or {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
				telemetry.SpoolMeta{}
			}
			st := sp.stats()
			int_out = i64(st.retained)
			int_sec = i64(st.rejected_full)
		}
		'spool_drop_newest' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			seqs := t_when_u64_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { seqs.free() }
			}
			min_b := telemetry.min_spool_bytes(lim)!
			mut sp := telemetry.open_spool_memory(telemetry.SpoolConfig{
				max_samples:     lim
				max_total_bytes: min_b
				canonical_unit:  units.unit_celsius()
				quality_policy:  .good_only
				loss_policy:     .drop_newest
				durability:      .memory_only
				recovery:        .strict_fail
			})!
			defer {
				sp.destroy()
			}
			for idx, seq_val in seqs {
				_ = sp.append(t_make_sample(1, 0, seq_val, i64(10 + idx), 20.0, units.unit_celsius(),
					.good))!
			}
			st := sp.stats()
			int_out = i64(st.retained)
			int_sec = i64(st.dropped_newest)
			mut cur := sp.replay_unacked()!
			defer {
				cur.destroy()
			}
			items_out = []json2.Any{cap: lim}
			for {
				item, has := cur.next(&bg, mut sp)!
				if !has {
					break
				}
				items_out << json2.Any(i64(item.sample.seq))
			}
		}
		'spool_drop_oldest_reopen' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			seqs := t_when_u64_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { seqs.free() }
			}
			min_b := telemetry.min_spool_bytes(lim)!
			cfg := telemetry.SpoolConfig{
				max_samples:     lim
				max_total_bytes: min_b
				canonical_unit:  units.unit_celsius()
				quality_policy:  .good_only
				loss_policy:     .drop_oldest
				durability:      .memory_only
				recovery:        .strict_fail
			}
			mut sp := telemetry.open_spool_memory(cfg)!
			defer {
				sp.destroy()
			}
			for idx, seq_val in seqs {
				_ = sp.append(t_make_sample(1, 0, seq_val, i64(10 + idx), 20.0, units.unit_celsius(),
					.good))!
			}
			mut raw := []u8{len: int(sp.size_bytes()), cap: int(sp.size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			_ = sp.copy_raw_bytes_into(mut raw)!
			mut sp2 := telemetry.open_spool_memory_from_bytes(raw, cfg)!
			defer {
				sp2.destroy()
			}
			st2 := sp2.stats()
			int_out = i64(st2.dropped_oldest)
			int_sec = i64(st2.retained)
			bool_out = st2.acked_seq == 0
			mut cur := sp2.replay_unacked()!
			defer {
				cur.destroy()
			}
			items_out = []json2.Any{cap: lim}
			for {
				item, has := cur.next(&bg, mut sp2)!
				if !has {
					break
				}
				items_out << json2.Any(i64(item.sample.seq))
			}
		}
		'spool_ack_compact_corrupt' {
			flip_off := int(ctx.when_int(case_id, 'int_arg')!)
			seqs := t_when_u64_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { seqs.free() }
			}
			min_b := telemetry.min_spool_bytes(4)!
			cfg := telemetry.SpoolConfig{
				max_samples:     4
				max_total_bytes: min_b
				canonical_unit:  units.unit_celsius()
				quality_policy:  .good_only
				loss_policy:     .fail_fast
				durability:      .memory_only
				recovery:        .strict_fail
			}
			mut sp := telemetry.open_spool_memory(cfg)!
			defer {
				sp.destroy()
			}
			mut seq2 := u64(0)
			for idx, seq_val in seqs {
				m := sp.append(t_make_sample(1, 0, seq_val, i64(10 + idx), 20.0, units.unit_celsius(),
					.good))!
				if idx == 1 {
					seq2 = m.journal_seq
				}
			}
			sp.ack_up_to(seq2)!
			_ = sp.compact_acked()!
			mut raw := []u8{len: int(sp.size_bytes()), cap: int(sp.size_bytes())}
			defer {
				unsafe { raw.free() }
			}
			_ = sp.copy_raw_bytes_into(mut raw)!
			mut sp2 := telemetry.open_spool_memory_from_bytes(raw, cfg)!
			defer {
				sp2.destroy()
			}
			int_out = i64(sp2.stats().acked_seq)
			mut cur := sp2.replay_unacked()!
			defer {
				cur.destroy()
			}
			items_out = []json2.Any{cap: 2}
			for {
				item, has := cur.next(&bg, mut sp2)!
				if !has {
					break
				}
				items_out << json2.Any(i64(item.sample.seq))
			}
			if flip_off >= 0 && flip_off < raw.len {
				raw[flip_off] ^= 0xff
			}
			if mut bad_sp := telemetry.open_spool_memory_from_bytes(raw, cfg) {
				bad_sp.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
				bool_out = true
			}
		}
		'telemetry_window_mixed_late' {
			win_sec := ctx.when_int(case_id, 'int_input')!
			mut tw := telemetry.new_telemetry_window(telemetry.TelemetryWindowConfig{
				canonical_unit: units.unit_celsius()
				quality_policy: .good_only
				window_config:  window.WindowConfig{
					kind:               .tumbling
					clock_domain:       .event_time
					late_policy:        .fail
					nan_policy:         .reject
					size:               time.Duration(win_sec) * time.second
					max_active_windows: 8
				}
			})!
			defer {
				tw.destroy()
			}
			_ = tw.accept_sample(t_make_sample(1, 0, 1, 2, 20.0, units.unit_celsius(), .good))!
			_ = tw.accept_sample(t_make_sample(1, 0, 2, 6, 303.15, units.unit_kelvin(), .good))!
			_ = tw.accept_sample(t_make_sample(1, 1, 3, 4, 80.0, units.unit_celsius(), .good))!
			_ = tw.accept_sample(t_make_sample(1, 0, 4, 5, 100.0, units.unit_celsius(), .bad))!

			mut wb := tw.advance_watermark(t_make_ts(win_sec))!
			defer {
				wb.destroy()
			}
			mut ch1_ok := false
			for i := 0; i < wb.len(); i++ {
				res := wb.at(i)!
				if res.sensor_id == 1 && res.channel_id == 0 {
					int_out = i64(res.stats.count())
					int_sec = i64(math.round(res.stats.mean()!))
				} else if res.sensor_id == 1 && res.channel_id == 1 {
					ch1_ok = math.abs(res.stats.mean()! - 80.0) < 1e-9
				}
			}
			bool_out = ch1_ok
			int_tert = i64(tw.stats().filtered_quality)

			_ = tw.accept_sample(t_make_sample(1, 0, 5, 3, 25.0, units.unit_celsius(), .good)) or {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
				telemetry.TelemetryAcceptStatus.unset
			}
		}
		'telemetry_unset_zero' {
			min_b := telemetry.min_spool_bytes(2)!
			if mut zsp := telemetry.open_spool_memory(telemetry.SpoolConfig{
				max_samples:     2
				max_total_bytes: min_b
				canonical_unit:  units.unit_celsius()
				quality_policy:  .good_only
				loss_policy:     .unset
				durability:      .memory_only
				recovery:        .strict_fail
			})
			{
				zsp.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			mut zero_sp := telemetry.TelemetrySpool{}
			_ = zero_sp.append(t_make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good)) or {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
				telemetry.SpoolMeta{}
			}
		}
		'gorilla_v2_roundtrip_seek' {
			n := int(ctx.when_int(case_id, 'int_input')!)
			iv := int(ctx.when_int(case_id, 'int_arg')!)
			gcfg := telemetry.GorillaConfig{
				restart_interval: iv
				fallback_policy:  .auto_raw
			}
			// 1. Regular series compresses >4x and seeks accurately from restart point
			mut reg_ts := []i64{len: n, cap: n}
			mut reg_vals := []f64{len: n, cap: n}
			defer {
				unsafe {
					reg_ts.free()
					reg_vals.free()
				}
			}
			for i := 0; i < n; i++ {
				reg_ts[i] = i64(1_700_000_000 + i) * i64(time.second)
				reg_vals[i] = 20.0 + f64(i / 8) * 0.25
			}
			mut blk := telemetry.encode_gorilla_block(reg_ts, reg_vals, gcfg)!
			defer {
				blk.destroy()
			}
			mut raw := []u8{len: blk.len(), cap: blk.len()}
			defer {
				unsafe { raw.free() }
			}
			_ = blk.copy_into(mut raw)!
			mut out_ts := []i64{len: n, cap: n}
			mut out_vals := []f64{len: n, cap: n}
			defer {
				unsafe {
					out_ts.free()
					out_vals.free()
				}
			}
			_ = telemetry.decode_gorilla_block_into(raw, mut out_ts, mut out_vals)!
			mut reg_ok := blk.header().encoding == .gorilla && blk.len() < (n * 16) / 4
			for i := 0; i < n; i++ {
				if out_ts[i] != reg_ts[i] || math.f64_bits(out_vals[i]) != math.f64_bits(reg_vals[i]) {
					reg_ok = false
					break
				}
			}
			seek_from := n - 32
			got_idx := telemetry.seek_gorilla_index_into(raw, seek_from, mut out_ts, mut out_vals)!
			mut seek_idx_ok := got_idx == 32
			for i := 0; i < got_idx && seek_idx_ok; i++ {
				if out_ts[i] != reg_ts[seek_from + i]
					|| math.f64_bits(out_vals[i]) != math.f64_bits(reg_vals[seek_from + i]) {
					seek_idx_ok = false
				}
			}
			got_ts := telemetry.seek_gorilla_timestamp_into(raw, reg_ts[seek_from], mut out_ts, mut
				out_vals)!
			mut seek_ts_ok := got_ts == 32
			for i := 0; i < got_ts && seek_ts_ok; i++ {
				if out_ts[i] != reg_ts[seek_from + i]
					|| math.f64_bits(out_vals[i]) != math.f64_bits(reg_vals[seek_from + i]) {
					seek_ts_ok = false
				}
			}
			// Verify duplicate timestamps straddling restart boundaries match linear scan
			dup_ts := [i64(1), 2, 5, 5, 5, 5, 5, 5, 6, 7]
			dup_vals := [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
			defer {
				unsafe {
					dup_ts.free()
					dup_vals.free()
				}
			}
			mut dblk := telemetry.encode_gorilla_block(dup_ts, dup_vals, telemetry.GorillaConfig{
				restart_interval: 4
				fallback_policy:  .force_gorilla
			})!
			defer {
				dblk.destroy()
			}
			mut draw := []u8{len: dblk.len(), cap: dblk.len()}
			defer {
				unsafe { draw.free() }
			}
			_ = dblk.copy_into(mut draw)!
			got_dup := telemetry.seek_gorilla_timestamp_into(draw, 5, mut out_ts, mut out_vals)!
			mut dup_ok := got_dup == 8
			for i := 0; i < got_dup && dup_ok; i++ {
				if out_ts[i] != dup_ts[2 + i]
					|| math.f64_bits(out_vals[i]) != math.f64_bits(dup_vals[2 + i]) {
					dup_ok = false
				}
			}
			int_out = i64(got_idx)
			bool_out = reg_ok && seek_idx_ok && seek_ts_ok && dup_ok

			// 2. Bit-exact IEEE-754 special patterns + min_i64/max_i64 under .force_gorilla
			sp_ts := [min_i64, max_i64, min_i64, i64(0), max_i64]
			sp_bits := [
				u64(0x0000_0000_0000_0000),
				u64(0x8000_0000_0000_0000),
				u64(0x7ff0_0000_0000_0000),
				u64(0xfff0_0000_0000_0000),
				u64(0x7ff8_0000_1234_5678),
			]
			mut sp_vals := []f64{len: sp_bits.len, cap: sp_bits.len}
			for i := 0; i < sp_bits.len; i++ {
				sp_vals[i] = math.f64_from_bits(sp_bits[i])
			}
			defer {
				unsafe {
					sp_ts.free()
					sp_bits.free()
					sp_vals.free()
				}
			}
			mut sp_blk := telemetry.encode_gorilla_block(sp_ts, sp_vals, telemetry.GorillaConfig{
				restart_interval: 4
				fallback_policy:  .force_gorilla
			})!
			defer {
				sp_blk.destroy()
			}
			mut sp_raw := []u8{len: sp_blk.len(), cap: sp_blk.len()}
			defer {
				unsafe { sp_raw.free() }
			}
			_ = sp_blk.copy_into(mut sp_raw)!
			mut sp_dec := telemetry.decode_gorilla_block(sp_raw)!
			defer {
				sp_dec.destroy()
			}
			sp_tv := sp_dec.timestamps_ns_view()!
			sp_vv := sp_dec.values_view()!
			mut special_ok := sp_dec.len() == sp_ts.len
			for i := 0; i < sp_ts.len; i++ {
				if sp_tv.at(i)! != sp_ts[i] || math.f64_bits(sp_vv.at(i)!) != sp_bits[i] {
					special_ok = false
					break
				}
			}

			// 3. Incompressible random block automatically falls back to .raw
			mut inc_ts := []i64{len: n, cap: n}
			mut inc_vals := []f64{len: n, cap: n}
			defer {
				unsafe {
					inc_ts.free()
					inc_vals.free()
				}
			}
			mut s_rng := u64(0x9e3779b97f4a7c15)
			for i := 0; i < n; i++ {
				s_rng = s_rng * u64(6364136223846793005) + u64(1442695040888963407)
				inc_ts[i] = i64(s_rng)
				s_rng = s_rng * u64(6364136223846793005) + u64(1442695040888963407)
				inc_vals[i] = math.f64_from_bits(s_rng)
			}
			mut inc_blk := telemetry.encode_gorilla_block(inc_ts, inc_vals, gcfg)!
			defer {
				inc_blk.destroy()
			}
			raw_expected := telemetry.gorilla_raw_block_bytes(n)!
			int_sec = i64(inc_blk.header().count)
			int_tert = if inc_blk.header().encoding == .raw { i64(2) } else { i64(1) }
			bool_sec = special_ok && inc_blk.len() == raw_expected
		}
		'gorilla_v2_corrupt_unset' {
			flip_off := int(ctx.when_int(case_id, 'int_arg')!)
			ts := [i64(100), 200, 300, 400]
			vals := [1.0, 1.5, 2.0, 2.5]
			defer {
				unsafe {
					ts.free()
					vals.free()
				}
			}
			if mut z0 := telemetry.encode_gorilla_block(ts, vals, telemetry.GorillaConfig{
				restart_interval: 16
				fallback_policy:  .unset
			})
			{
				z0.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut zero_iv_ok := false
			if mut z1 := telemetry.encode_gorilla_block(ts, vals, telemetry.GorillaConfig{
				restart_interval: 0
				fallback_policy:  .auto_raw
			})
			{
				z1.destroy()
			} else {
				zero_iv_ok = errors.code_of(err) == telemetry.err_invalid_config
				errors.destroy_error(err)
			}
			bool_out = zero_iv_ok

			mut blk := telemetry.encode_gorilla_block(ts, vals, telemetry.GorillaConfig{
				restart_interval: 16
				fallback_policy:  .force_gorilla
			})!
			defer {
				blk.destroy()
			}
			mut raw := []u8{len: blk.len(), cap: blk.len()}
			defer {
				unsafe { raw.free() }
			}
			_ = blk.copy_into(mut raw)!
			trunc := unsafe { raw[0..raw.len - 1] }
			if mut zt := telemetry.decode_gorilla_block(trunc) {
				zt.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if flip_off >= 0 && flip_off < raw.len {
				raw[flip_off] ^= 0xff
			}
			if mut zc := telemetry.decode_gorilla_block(raw) {
				zc.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
				bool_sec = true
			}
		}
		'spool_v2_v1_compat_finite' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			seqs := t_when_u64_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { seqs.free() }
			}
			// 1. Write 2 legacy v1 TSMP records, reopen under SpoolBlockConfig, append 1 TSMB v2 block of 3 samples
			min_v1 := telemetry.min_spool_bytes(lim)!
			mut sp1 := telemetry.open_spool_memory(telemetry.SpoolConfig{
				max_samples:     lim
				max_total_bytes: min_v1
				canonical_unit:  units.unit_celsius()
				quality_policy:  .good_only
				loss_policy:     .drop_oldest
				durability:      .memory_only
				recovery:        .strict_fail
			})!
			defer {
				sp1.destroy()
			}
			_ = sp1.append(t_make_sample(1, 0, seqs[0], 10, 20.0, units.unit_celsius(), .good))!
			_ = sp1.append(t_make_sample(1, 0, seqs[1], 11, 21.0, units.unit_celsius(), .good))!
			mut v1_bytes := []u8{len: int(sp1.size_bytes()), cap: int(sp1.size_bytes())}
			defer {
				unsafe { v1_bytes.free() }
			}
			_ = sp1.copy_raw_bytes_into(mut v1_bytes)!

			bcfg := telemetry.SpoolBlockConfig{
				max_records:       lim
				max_block_samples: 32
				max_block_bytes:   2048
				max_total_bytes:   telemetry.min_block_spool_bytes(lim, 2048)!
				canonical_unit:    units.unit_celsius()
				quality_policy:    .good_only
				loss_policy:       .drop_oldest
				durability:        .memory_only
				recovery:          .strict_fail
				gorilla:           telemetry.GorillaConfig{
					restart_interval: 16
					fallback_policy:  .auto_raw
				}
			}
			mut sp2 := telemetry.open_block_spool_memory_from_bytes(v1_bytes, bcfg)!
			defer {
				sp2.destroy()
			}
			mut blk_samples := []telemetry.Sample{cap: 3}
			defer {
				unsafe { blk_samples.free() }
			}
			for i := 2; i < seqs.len; i++ {
				blk_samples << t_make_sample(1, 0, seqs[i], i64(20 + i), 298.15 + f64(i),
					units.unit_kelvin(), .good)
			}
			_ = sp2.append_block(blk_samples)!
			int_sec = i64(sp2.stats().retained)

			mut cur := sp2.replay_unacked()!
			defer {
				cur.destroy()
			}
			items_out = []json2.Any{cap: seqs.len}
			mut kel_ok := true
			mut rec_complete_ok := true
			for {
				item, has := cur.next(&bg, mut sp2)!
				if !has {
					break
				}
				items_out << json2.Any(i64(item.sample.seq))
				if item.sample.seq == seqs[2] && math.abs(item.sample.quantity.value() - 27.0) > 1e-6 {
					kel_ok = false
				}
				if item.journal_seq <= 2 {
					if !item.record_complete {
						rec_complete_ok = false
					}
				} else if item.sample.seq == seqs[seqs.len - 1] {
					if !item.record_complete {
						rec_complete_ok = false
					}
				} else if item.record_complete {
					rec_complete_ok = false
				}
			}
			int_out = i64(items_out.len)
			bool_out = kel_ok && rec_complete_ok && items_out.len == seqs.len

			// 2. Verify finite-value contract on decode_sample_block: inject NaN bits into a valid raw TSGB inside TSMB
			one_s := [t_make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good)]
			defer {
				unsafe { one_s.free() }
			}
			mut tsmb_blk := telemetry.encode_sample_block_v2(one_s, units.unit_celsius(),
				telemetry.GorillaConfig{
					restart_interval: 16
					fallback_policy:  .force_raw
				})!
			defer {
				tsmb_blk.destroy()
			}
			mut crafted := []u8{len: tsmb_blk.len(), cap: tsmb_blk.len()}
			defer {
				unsafe { crafted.free() }
			}
			_ = tsmb_blk.copy_into(mut crafted)!
			// Embedded TSGB starts at 48 + 17 + 8 + 1 = 74; raw val_0 is at last 8 bytes
			g_off := telemetry.spool_block_header_bytes + 17 + 8 + 1
			t_write_u64_le(mut crafted, crafted.len - 8, u64(0x7ff8_0000_1234_5678))
			g_sub := unsafe { crafted[g_off..crafted.len] }
			t_write_u32_le(mut crafted, g_off + 20, t_crc32c_skip(g_sub, 20))
			t_write_u32_le(mut crafted, 44, t_crc32c_skip(crafted, 44))
			// Confirm low-level Gorilla codec preserves exact NaN bits while decode_sample_block rejects 50211!
			mut g_dec := telemetry.decode_gorilla_block(g_sub)!
			defer {
				g_dec.destroy()
			}
			g_vv := g_dec.values_view()!
			bool_sec = tsmb_blk.gorilla_header().encoding == .raw
				&& math.f64_bits(g_vv.at(0)!) == u64(0x7ff8_0000_1234_5678)
			if mut z_sb := telemetry.decode_sample_block(crafted, units.unit_celsius()) {
				z_sb.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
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
			if category != '' {
				category.free()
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

fn test_flow_telemetry_contract() ! {
	cases := [
		'sample-validate-and-unit-conversion',
		'sample-batch-soa-unit-normalization-and-quality',
		'sample-batch-dimension-mismatch-and-full-atomic',
		'sensor-ref-read-and-canceled-context',
		'spool-fail-fast-full-atomic',
		'spool-drop-newest-loss-accounting',
		'spool-drop-oldest-bounded-ring-and-reopen',
		'spool-ack-compact-and-corrupt-fail-closed',
		'telemetry-window-mixed-unit-aggregation-and-late',
		'telemetry-unset-policy-and-zero-value-rejected',
		'gorilla-v2-bit-exact-compression-fallback-and-seek',
		'gorilla-v2-corrupt-and-unset-policy-fail-closed',
		'spool-v2-tsmb-backward-compat-v1-and-finite-reject',
	]
	defer {
		unsafe { cases.free() }
	}
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'flow-telemetry'
		test:     'tools.drift.tests.flow_telemetry_drift_test#test_flow_telemetry_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_telemetry_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
