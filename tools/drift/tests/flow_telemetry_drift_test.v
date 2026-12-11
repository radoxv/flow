module main

import base.clock
import base.context as bctx
import base.errors
import drift_v
import flow.telemetry
import flow.window
import kernels.units
import math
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
