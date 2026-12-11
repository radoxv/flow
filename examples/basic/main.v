module main

import base.clock
import base.context as bctx
import base.errors
import base.resources
import flow
import flow.telemetry
import flow.window
import kernels.units
import time

struct ExampleSink {
mut:
	sum int
}

fn example_sink_write(mut _ bctx.Context, batch &flow.Batch[int], user_data voidptr) !int {
	mut s := unsafe { &ExampleSink(user_data) }
	for i := 0; i < batch.len(); i++ {
		v := batch.at(i)!
		s.sum += v
	}
	return batch.len()
}

fn example_double_even(mut _ bctx.Context, v int, _ voidptr) !(int, bool) {
	if v % 2 != 0 {
		return 0, false
	}
	return v * 2, true
}

fn run_example() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	// 1. Core flow: bounded Channel[int], fused batch pipeline, and CheckpointStore
	mut ch := flow.new_channel[int](flow.ChannelConfig{
		capacity:     4
		backpressure: .fail_fast
	})!
	defer {
		ch.destroy()
	}
	_ = ch.send(mut bg, 10)!
	_ = ch.send(mut bg, 20)!
	ch.close()
	v1, has1 := ch.recv(mut bg)!
	v2, has2 := ch.recv(mut bg)!
	assert has1 && has2 && v1 == 10 && v2 == 20

	mut src_items := [1, 2, 3, 4]
	defer {
		unsafe { src_items.free() }
	}
	mut slice_src := flow.new_slice_source[int](src_items, 0)!
	src_ref := slice_src.as_source_ref()
	mut stages := [flow.new_stage_ref[int](example_double_even, unsafe { nil })!]
	defer {
		unsafe { stages.free() }
	}
	mut batch := flow.new_batch[int](flow.BatchConfig{
		capacity: 4
	})!
	defer {
		batch.destroy()
	}
	mut sink_state := ExampleSink{}
	sink_ref := flow.new_batch_sink_ref[int](example_sink_write, voidptr(&sink_state))!
	rep := flow.run_batch_pipeline[int](mut bg, src_ref, stages, mut batch, sink_ref,
		flow.PipelineConfig[int]{
			max_items: resources.unlimited_limit()
		})!
	assert rep.items_written == 2 && sink_state.sum == 12

	mut ckpt_store := flow.open_checkpoint_store_memory(flow.CheckpointStoreConfig{
		pipeline_id:     'basic-example'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 32
		max_total_bytes: 512
	})!
	defer {
		ckpt_store.destroy()
	}
	mut state_bytes := [u8(`o`), `k`]
	defer {
		unsafe { state_bytes.free() }
	}
	_ = ckpt_store.save(&bg, 1, 4, 0, false, state_bytes)!

	// 2. flow.window: WatermarkTracker + tumbling WindowEngine
	mut wt := window.new_watermark_tracker(window.WatermarkConfig{
		source_count:         2
		max_out_of_orderness: 100
		order_policy:         .clamp_monotonic
	})!
	defer {
		wt.destroy()
	}
	_ = wt.observe_ns(0, 1000)!
	_ = wt.observe_ns(1, 900)!
	assert (wt.current() or { i64(0) }) == 800

	mut eng := window.new_window_engine(window.WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        .drop
		nan_policy:         .reject
		size:               10 * time.second
		max_active_windows: 4
	})!
	defer {
		eng.destroy()
	}
	_ = eng.accept_ns(1, 2 * i64(time.second), 10.0)!
	_ = eng.accept_ns(1, 7 * i64(time.second), 20.0)!
	mut wb := eng.advance_watermark_ns(10 * i64(time.second))!
	defer {
		wb.destroy()
	}
	assert wb.len() == 1 && wb.at(0)!.stats.count() == 2

	// 3. flow.telemetry: Sample, SampleBatch, TelemetrySpool, and TelemetryWindow
	ts0 := clock.new_timestamp(2, 0, 0, .utc_z, 0, .manual)!
	ts1 := clock.new_timestamp(6, 0, 0, .utc_z, 0, .manual)!
	s_c := telemetry.new_sample(1, 0, 1, ts0, units.new_quantity(20.0, units.unit_celsius())!,
		.good)!
	s_k := telemetry.new_sample(1, 0, 2, ts1, units.new_quantity(303.15, units.unit_kelvin())!,
		.good)!

	mut sb := telemetry.new_sample_batch(telemetry.SampleBatchConfig{
		capacity:       4
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		sb.destroy()
	}
	_ = sb.push(s_c)!
	_ = sb.push(s_k)!
	assert sb.len() == 2

	min_b := telemetry.min_spool_bytes(4)!
	mut spool := telemetry.open_spool_memory(telemetry.SpoolConfig{
		max_samples:     4
		max_total_bytes: min_b
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	})!
	defer {
		spool.destroy()
	}
	_ = spool.append(s_c)!
	m2 := spool.append(s_k)!
	spool.ack_up_to(m2.journal_seq)!
	_ = spool.compact_acked()!

	mut tw := telemetry.new_telemetry_window(telemetry.TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			size:               10 * time.second
			max_active_windows: 4
		}
	})!
	defer {
		tw.destroy()
	}
	_ = tw.accept_batch(&sb)!
	mut tw_batch := tw.advance_watermark(clock.new_timestamp(10, 0, 0, .utc_z, 0, .manual)!)!
	defer {
		tw_batch.destroy()
	}
	assert tw_batch.len() == 1
	res := tw_batch.at(0)!
	mean_val := res.stats.mean()!
	mean_str := mean_val.str()
	msg := 'flow basic example ok: mean_c=' + mean_str
	println(msg)
	unsafe {
		msg.free()
		mean_str.free()
	}
}

fn main() {
	run_example() or {
		eprintln(err.msg())
		errors.destroy_error(err)
		exit(1)
	}
}
