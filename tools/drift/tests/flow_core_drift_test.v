module main

import base.context as bctx
import base.errors
import base.resources
import drift_v
import flow
import os
import storage.journal
import sync
import time
import x.json2

fn d_when_int_list(ctx &drift_v.DriftContext, case_id string, key string) ![]int {
	raw := ctx.when_any(case_id, key)!
	arr := raw.as_array()
	mut out := []int{cap: arr.len}
	for item in arr {
		out << item.int()
	}
	return out
}

fn d_bytes_from_text(s string) []u8 {
	mut out := []u8{len: s.len, cap: s.len}
	for i in 0 .. s.len {
		out[i] = s[i]
	}
	return out
}

fn d_text_from_bytes(b []u8) string {
	if b.len == 0 {
		return ''
	}
	return b.bytestr()
}

struct DriftParkedArgs {
mut:
	ch       flow.Channel[int]
	ctx      bctx.Context
	entered  &sync.Semaphore = unsafe { nil }
	done     &sync.Semaphore = unsafe { nil }
	err_code int
	category string
}

fn drift_parked_sender(mut a DriftParkedArgs) {
	a.entered.post()
	if _ := a.ch.send(mut a.ctx, 99) {
		a.err_code = 0
	} else {
		a.err_code = errors.code_of(err)
		a.category = errors.code_name(errors.category_of(err))
		errors.destroy_error(err)
	}
	a.done.post()
}

struct DriftSink {
mut:
	items []int
}

fn drift_sink_write(mut _ bctx.Context, batch &flow.Batch[int], user_data voidptr) !int {
	mut s := unsafe { &DriftSink(user_data) }
	for i in 0 .. batch.len() {
		v := batch.at(i)!
		if s.items.len < s.items.cap {
			s.items << v
		}
	}
	return batch.len()
}

fn drift_filter_even_double(mut _ bctx.Context, v int, _ voidptr) !(int, bool) {
	if v % 2 != 0 {
		return 0, false
	}
	return v * 2, true
}

fn run_flow_core_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_ter := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	match op {
		'channel_fifo_conservation' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			samples := d_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut ch := flow.new_channel[int](flow.ChannelConfig{
				capacity:     lim
				backpressure: .fail_fast
			})!
			defer {
				ch.destroy()
			}
			for s in samples {
				_ = ch.send(mut bg, s)!
			}
			ch.close()
			items_out = []json2.Any{cap: samples.len}
			for {
				v, has := ch.recv(mut bg)!
				if !has {
					break
				}
				items_out << json2.Any(i64(v))
			}
			_, after_eos := ch.recv(mut bg)!
			bool_out = !after_eos
			st := ch.stats()
			int_out = i64(st.enqueued)
			int_sec = i64(st.dequeued)
			int_ter = i64(st.offered)
		}
		'channel_fail_fast' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			samples := d_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut ch := flow.new_channel[int](flow.ChannelConfig{
				capacity:     lim
				backpressure: .fail_fast
			})!
			defer {
				ch.destroy()
			}
			for s in samples {
				if _ := ch.send(mut bg, s) {
				} else {
					ok = false
					err_code = '${errors.code_of(err)}'
					category = errors.code_name(errors.category_of(err))
					errors.destroy_error(err)
				}
			}
			st := ch.stats()
			int_out = i64(ch.len())
			int_sec = i64(st.rejected_full)
			int_ter = i64(st.offered)
			ch.close()
			items_out = []json2.Any{cap: lim}
			for {
				v, has := ch.recv(mut bg)!
				if !has {
					break
				}
				items_out << json2.Any(i64(v))
			}
		}
		'channel_drop_newest' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			samples := d_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut ch := flow.new_channel[int](flow.ChannelConfig{
				capacity:     lim
				backpressure: .drop_newest
			})!
			defer {
				ch.destroy()
			}
			for s in samples {
				_ = ch.send(mut bg, s)!
			}
			st := ch.stats()
			int_out = i64(st.enqueued)
			int_sec = i64(st.dropped_newest)
			int_ter = i64(st.offered)
			ch.close()
			items_out = []json2.Any{cap: lim}
			for {
				v, has := ch.recv(mut bg)!
				if !has {
					break
				}
				items_out << json2.Any(i64(v))
			}
		}
		'channel_drop_oldest' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			samples := d_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut ch := flow.new_channel[int](flow.ChannelConfig{
				capacity:     lim
				backpressure: .drop_oldest
			})!
			defer {
				ch.destroy()
			}
			mut ev_strs := []string{cap: samples.len}
			defer {
				unsafe { ev_strs.free() }
			}
			mut all_ev_ok := true
			for s in samples {
				sr := ch.send(mut bg, s)!
				if sr.status == .dropped_oldest {
					if !sr.has_evicted {
						all_ev_ok = false
					}
					ev_strs << '${sr.evicted}'
				}
			}
			bool_out = all_ev_ok
			text_out = ev_strs.join(',')
			st := ch.stats()
			int_out = i64(st.offered)
			int_sec = i64(st.dropped_oldest)
			ch.close()
			items_out = []json2.Any{cap: lim}
			for {
				v, has := ch.recv(mut bg)!
				if !has {
					break
				}
				items_out << json2.Any(i64(v))
			}
		}
		'channel_block_cancel_close' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut ch := flow.new_channel[int](flow.ChannelConfig{
				capacity:     lim
				backpressure: .block
			})!
			defer {
				ch.destroy()
			}
			_ = ch.send(mut bg, 1)!
			mut cctx, mut cancel := bctx.with_cancel_bounded(mut bg, 8, 8)!
			defer {
				cancel.close()
				cctx.destroy()
			}
			mut entered := sync.new_semaphore()
			mut done := sync.new_semaphore()
			defer {
				entered.destroy()
				done.destroy()
				unsafe {
					free(entered)
					free(done)
				}
			}
			mut pargs := &DriftParkedArgs{
				ch:      ch.clone_handle()!
				ctx:     cctx
				entered: entered
				done:    done
			}
			defer {
				pargs.ch.destroy()
				unsafe { free(pargs) }
			}
			t := spawn drift_parked_sender(mut pargs)
			entered.wait()
			mut parked := false
			for _ in 0 .. 200 {
				if ch.stats().blocked_sends == 1 {
					parked = true
					break
				}
				time.sleep(1 * time.millisecond)
			}
			assert parked
			cancel.cancel()
			done.wait()
			t.wait()

			ok = false
			err_code = '${pargs.err_code}'
			category = pargs.category
			bool_sec = pargs.err_code == flow.err_canceled
			int_out = i64(ch.len())

			ch.close()
			if _ := ch.send(mut bg, 2) {
			} else {
				int_sec = i64(errors.code_of(err))
				bool_out = errors.code_of(err) == flow.err_closed
				errors.destroy_error(err)
			}
		}
		'channel_unset_zero' {
			if mut ch := flow.new_channel[int](flow.ChannelConfig{
				capacity:     4
				backpressure: .unset
			}) {
				ch.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			mut zch := flow.Channel[int]{}
			if _ := zch.try_send(1) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'pipeline_fused_batch' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			samples := d_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut ssrc := flow.new_slice_source[int](samples, 0)!
			stg := flow.new_stage_ref[int](drift_filter_even_double, unsafe { nil })!
			mut batch := flow.new_batch[int](flow.BatchConfig{
				capacity: lim
			})!
			defer {
				batch.destroy()
			}
			mut dsink := DriftSink{
				items: []int{cap: samples.len}
			}
			defer {
				unsafe { dsink.items.free() }
			}
			sink_ref := flow.new_batch_sink_ref[int](drift_sink_write, voidptr(&dsink))!
			rep := flow.run_batch_pipeline[int](mut bg, ssrc.as_source_ref(), [stg], mut
				batch, sink_ref, flow.PipelineConfig[int]{
					max_items: resources.unlimited_limit()
				})!
			int_out = i64(rep.items_read)
			int_sec = i64(rep.items_filtered)
			int_ter = i64(rep.items_written)
			bool_out = rep.reached_eof
			items_out = []json2.Any{cap: dsink.items.len}
			for v in dsink.items {
				items_out << json2.Any(i64(v))
			}
		}
		'checkpoint_save_monotonic' {
			pid := ctx.when_str(case_id, 'text_arg')!
			tmp_dir := os.temp_dir()
			fpath := tmp_dir + '/flow_drift_ckpt_monotonic.jrnl'
			defer {
				if os.exists(fpath) {
					os.rm(fpath) or { errors.destroy_error(err) }
				}
				unsafe {
					tmp_dir.free()
					fpath.free()
				}
			}
			if os.exists(fpath) {
				os.rm(fpath) or { errors.destroy_error(err) }
			}
			mut st := flow.open_checkpoint_store_file(fpath, flow.CheckpointStoreConfig{
				pipeline_id:     pid
				delivery:        .at_least_once
				durability:      .buffered_write
				recovery:        .strict_fail
				max_state_bytes: 64
				max_total_bytes: 4096
			})!
			defer {
				st.destroy()
			}
			s1 := d_bytes_from_text('s1')
			defer {
				unsafe { s1.free() }
			}
			m1 := st.save(&bg, 1, 10, 0, false, s1)!
			bool_out = m1.synced
			st.sync()!
			s2 := d_bytes_from_text('s2')
			defer {
				unsafe { s2.free() }
			}
			_ = st.save(&bg, 2, 25, 0, false, s2)!

			mut rej_ep := false
			if _ := st.save(&bg, 2, 30, 0, false, s2) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				rej_ep = errors.code_of(err) == flow.err_checkpoint_conflict
				errors.destroy_error(err)
			}
			mut rej_off := false
			if _ := st.save(&bg, 3, 20, 0, false, s2) {
			} else {
				rej_off = errors.code_of(err) == flow.err_checkpoint_conflict
				errors.destroy_error(err)
			}
			bool_sec = rej_ep && rej_off
			mut ck, has := st.latest()!
			defer {
				ck.destroy()
			}
			if has {
				int_out = i64(ck.epoch())
				int_sec = i64(ck.source_offset())
				text_out = d_text_from_bytes(ck.state_view())
			}
		}
		'checkpoint_corrupt_mismatch' {
			pid := ctx.when_str(case_id, 'text_arg')!
			wrong_pid := ctx.when_str(case_id, 'text_extra')!
			flip_off := int(ctx.when_int(case_id, 'int_arg')!)
			mut st := flow.open_checkpoint_store_memory(flow.CheckpointStoreConfig{
				pipeline_id:     pid
				delivery:        .at_least_once
				durability:      .memory_only
				recovery:        .strict_fail
				max_state_bytes: 64
				max_total_bytes: 4096
			})!
			defer {
				st.destroy()
			}
			s1 := d_bytes_from_text('s1')
			defer {
				unsafe { s1.free() }
			}
			_ = st.save(&bg, 1, 10, 0, false, s1)!
			raw_len := int(st.size_bytes())
			mut raw := []u8{len: raw_len, cap: raw_len}
			defer {
				unsafe { raw.free() }
			}
			_ = st.copy_raw_bytes_into(mut raw)!

			if mut bad_pid := flow.open_checkpoint_store_memory_from_bytes(raw, flow.CheckpointStoreConfig{
				pipeline_id:     wrong_pid
				delivery:        .at_least_once
				durability:      .memory_only
				recovery:        .strict_fail
				max_state_bytes: 64
				max_total_bytes: 4096
			}) {
				bad_pid.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			raw[flip_off] ^= 0x01
			if mut bad_crc := flow.open_checkpoint_store_memory_from_bytes(raw, flow.CheckpointStoreConfig{
				pipeline_id:     pid
				delivery:        .at_least_once
				durability:      .memory_only
				recovery:        .strict_fail
				max_state_bytes: 64
				max_total_bytes: 4096
			}) {
				bad_crc.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'checkpoint_compact_reopen' {
			pid := ctx.when_str(case_id, 'text_arg')!
			cfg := flow.CheckpointStoreConfig{
				pipeline_id:     pid
				delivery:        .at_least_once
				durability:      .memory_only
				recovery:        .strict_fail
				max_state_bytes: 64
				max_total_bytes: 4096
			}
			mut st := flow.open_checkpoint_store_memory(cfg)!
			defer {
				st.destroy()
			}
			states := ['s1', 's2', 's3']
			for idx in 0 .. states.len {
				sb := d_bytes_from_text(states[idx])
				_ = st.save(&bg, u64(idx + 1), u64((idx + 1) * 10), 0, false, sb) or {
					unsafe { sb.free() }
					return err
				}
				unsafe { sb.free() }
			}
			size_before := st.size_bytes()
			_ = st.compact()!
			size_after := st.size_bytes()
			bool_out = size_after < size_before

			raw_len := int(size_after)
			mut raw := []u8{len: raw_len, cap: raw_len}
			defer {
				unsafe { raw.free() }
			}
			_ = st.copy_raw_bytes_into(mut raw)!

			mut st2 := flow.open_checkpoint_store_memory_from_bytes(raw, cfg)!
			defer {
				st2.destroy()
			}
			mut ck, has := st2.latest()!
			defer {
				ck.destroy()
			}
			if has {
				int_out = i64(ck.epoch())
				int_sec = i64(ck.source_offset())
				text_out = d_text_from_bytes(ck.state_view())
			}
			s4 := d_bytes_from_text('s4')
			defer {
				unsafe { s4.free() }
			}
			m4 := st2.save(&bg, 4, 40, 0, false, s4)!
			int_ter = i64(m4.epoch)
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
	obs_map['int_tertiary'] = json2.Any(int_ter)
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

fn test_flow_core_contract() ! {
	_ = journal.RecoveryMode.strict_fail
	cases := [
		'channel-fifo-and-conservation',
		'channel-fail-fast-full-atomic',
		'channel-drop-newest-accounting',
		'channel-drop-oldest-eviction-handoff',
		'channel-block-canceled-context-and-closed',
		'channel-unset-policy-and-zero-value-rejected',
		'pipeline-fused-filter-map-and-batch-flush',
		'checkpoint-save-restore-and-monotonic-conflict',
		'checkpoint-corrupt-and-pipeline-mismatch-fails-closed',
		'checkpoint-compact-and-reopen-preserves-latest',
	]
	defer {
		unsafe { cases.free() }
	}
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'flow-core'
		test:     'tools.drift.tests.flow_core_drift_test#test_flow_core_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_flow_core_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
