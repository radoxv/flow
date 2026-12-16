module flow

import base.context as bctx
import base.errors
import base.resources
import os
import storage.pages
import sync
import tasks.byteio
import time

struct HeapItem {
mut:
	id  int
	ptr &int = unsafe { nil }
}

fn new_heap_item(id int) HeapItem {
	mut p := unsafe { &int(vcalloc(int(sizeof(int)))) }
	if p == unsafe { nil } {
		panic('oom')
	}
	unsafe {
		*p = id
	}
	return HeapItem{
		id:  id
		ptr: p
	}
}

fn destroy_heap_item(item HeapItem, user_data voidptr) {
	if item.ptr != unsafe { nil } {
		unsafe { free(item.ptr) }
	}
	if user_data != unsafe { nil } {
		mut cnt := unsafe { &int(user_data) }
		unsafe {
			(*cnt)++
		}
	}
}

struct VecSink {
mut:
	items      []int
	cap_limit  int
	script     []int
	script_idx int
	fail_after int
	calls      int
	saw_synced bool
	store_ref  &CheckpointStore = unsafe { nil }
}

fn vec_sink_write(mut _ bctx.Context, batch &Batch[int], user_data voidptr) !int {
	mut s := unsafe { &VecSink(user_data) }
	if s.store_ref != unsafe { nil } {
		if s.store_ref.synced_epoch() > 0 {
			s.saw_synced = true
		}
	}
	s.calls++
	if s.fail_after > 0 && s.calls == s.fail_after {
		return errors.new_literal(err_io_failed, .unavailable, 'injected sink failure')
	}
	mut to_write := batch.len()
	if s.script_idx < s.script.len {
		to_write = s.script[s.script_idx]
		s.script_idx++
		if to_write <= 0 || to_write > batch.len() {
			return to_write
		}
	}
	for i in 0 .. to_write {
		v := batch.at(i)!
		if s.items.len < s.items.cap {
			s.items << v
		}
	}
	return to_write
}

fn filter_even_double(mut _ bctx.Context, v int, _ voidptr) !(int, bool) {
	if v % 2 != 0 {
		return 0, false
	}
	return v * 2, true
}

fn stage_fail_on_three(mut _ bctx.Context, v int, _ voidptr) !(int, bool) {
	if v == 3 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'boom on 3')
	}
	return v, true
}

struct HeapSrcState {
mut:
	next_id int
	limit   int
}

fn heap_src_next(mut _ bctx.Context, user_data voidptr) !(HeapItem, bool) {
	mut st := unsafe { &HeapSrcState(user_data) }
	if st.next_id >= st.limit {
		return HeapItem{}, false
	}
	st.next_id++
	return new_heap_item(st.next_id), true
}

fn heap_filter_even(mut _ bctx.Context, item HeapItem, _ voidptr) !(HeapItem, bool) {
	if item.id % 2 != 0 {
		return item, false
	}
	return item, true
}

struct HeapSinkState {
mut:
	dropped &int = unsafe { nil }
	count   int
}

fn heap_sink_write(mut _ bctx.Context, batch &Batch[HeapItem], user_data voidptr) !int {
	mut st := unsafe { &HeapSinkState(user_data) }
	for i in 0 .. batch.len() {
		it := batch.at(i)!
		destroy_heap_item(it, voidptr(st.dropped))
		st.count++
	}
	return batch.len()
}

struct MemWriter {
mut:
	buf []u8
}

fn mem_writer_fn(user_data voidptr, src []u8) !int {
	mut w := unsafe { &MemWriter(user_data) }
	for b in src {
		if w.buf.len < w.buf.cap {
			w.buf << b
		}
	}
	return src.len
}

fn test_channel_configs_and_zero_values() {
	if mut c := new_channel[int](ChannelConfig{
		capacity:     4
		backpressure: .unset
	}) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if mut c := new_channel[int](ChannelConfig{
		capacity:     0
		backpressure: .fail_fast
	}) {
		c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut zch := Channel[int]{}
	defer {
		zch.destroy()
	}
	assert zch.len() == 0
	assert zch.cap() == 0
	assert !zch.is_closed()
	if _ := zch.try_send(1) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	if _ := zch.try_recv() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	if _ := zch.send(mut bg, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	if _, _ := zch.recv(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
}

fn assert_channel_send_err(mut ch Channel[int], mut bg bctx.Context, val int, expected_code int) {
	if _ := ch.send(mut bg, val) {
		assert false
	} else {
		assert errors.code_of(err) == expected_code
		errors.destroy_error(err)
	}
}

fn assert_channel_try_send_err(mut ch Channel[int], val int, expected_code int) {
	if _ := ch.try_send(val) {
		assert false
	} else {
		assert errors.code_of(err) == expected_code
		errors.destroy_error(err)
	}
}

struct FailFastProbe {
mut:
	ch Channel[int]
	bg bctx.Context
}

fn test_channel_fail_fast_and_try_ops() ! {
	mut p := &FailFastProbe{
		bg: bctx.background()
		ch: new_channel[int](ChannelConfig{
			capacity:      2
			backpressure:  .fail_fast
			zero_on_clear: true
		})!
	}
	defer {
		p.ch.destroy()
		p.bg.destroy()
		unsafe { free(p) }
	}
	s1 := p.ch.try_send(10)!
	s2 := p.ch.try_send(20)!
	s3 := p.ch.try_send(30)!
	assert s1 && s2 && !s3
	if _ := p.ch.send(mut p.bg, 40) {
		assert false
	} else {
		assert errors.code_of(err) == err_full
		errors.destroy_error(err)
	}
	r1 := p.ch.try_recv()!
	assert r1.status == .item && r1.value == 10
	r2 := p.ch.try_recv()!
	assert r2.status == .item && r2.value == 20
	r3 := p.ch.try_recv()!
	assert r3.status == .empty
	p.ch.close()
	r4 := p.ch.try_recv()!
	assert r4.status == .closed
	if _ := p.ch.try_send(50) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	st_ff := p.ch.stats()
	assert st_ff.offered == 5
	assert st_ff.enqueued == 2
	assert st_ff.dequeued == 2
	assert st_ff.rejected_full == 2
	assert st_ff.closed_sends == 1
}

fn test_channel_drop_newest_and_drop_oldest() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut ch_dn := new_channel[int](ChannelConfig{
		capacity:     2
		backpressure: .drop_newest
	})!
	defer {
		ch_dn.destroy()
	}
	dn1 := ch_dn.send(mut bg, 1)!
	dn2 := ch_dn.send(mut bg, 2)!
	dn3 := ch_dn.send(mut bg, 3)!
	assert dn1.status == .accepted && dn2.status == .accepted && dn3.status == .dropped_newest
	ch_dn.close()
	v1, ok1 := ch_dn.recv(mut bg)!
	v2, ok2 := ch_dn.recv(mut bg)!
	_, ok3 := ch_dn.recv(mut bg)!
	assert ok1 && v1 == 1 && ok2 && v2 == 2 && !ok3

	mut ch_do := new_channel[int](ChannelConfig{
		capacity:     2
		backpressure: .drop_oldest
	})!
	defer {
		ch_do.destroy()
	}
	_ = ch_do.send(mut bg, 100)!
	_ = ch_do.send(mut bg, 200)!
	sr := ch_do.send(mut bg, 300)!
	assert sr.status == .dropped_oldest && sr.has_evicted && sr.evicted == 100
	st_do := ch_do.stats()
	assert st_do.offered == 3 && st_do.enqueued == 3 && st_do.dropped_oldest == 1
	assert st_do.current_len == 2
	a, _ := ch_do.recv(mut bg)!
	b, _ := ch_do.recv(mut bg)!
	assert a == 200 && b == 300
}

struct ParkedWaiterArgs {
mut:
	ch       Channel[int]
	ctx      bctx.Context
	entered  &sync.Semaphore = unsafe { nil }
	done     &sync.Semaphore = unsafe { nil }
	err_code int
}

fn parked_sender_worker(mut args ParkedWaiterArgs) {
	args.entered.post()
	if _ := args.ch.send(mut args.ctx, 99) {
		args.err_code = 0
	} else {
		args.err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	args.done.post()
}

fn parked_receiver_worker(mut args ParkedWaiterArgs) {
	args.entered.post()
	if _, ok := args.ch.recv(mut args.ctx) {
		args.err_code = if ok { 0 } else { -1 }
	} else {
		args.err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	args.done.post()
}

fn test_channel_parked_waiter_cancel_handoff_and_close() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut ch := new_channel[int](ChannelConfig{
		capacity:     1
		backpressure: .block
	})!
	defer {
		ch.destroy()
	}
	_ = ch.send(mut bg, 1)!

	// 1. Barrier-controlled parked sender cancel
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
	mut args := &ParkedWaiterArgs{
		ch:      ch.clone_handle()!
		ctx:     cctx
		entered: entered
		done:    done
	}
	defer {
		args.ch.destroy()
		unsafe { free(args) }
	}
	t := spawn parked_sender_worker(mut args)
	entered.wait()
	time.sleep(5 * time.millisecond)
	cancel.cancel()
	done.wait()
	t.wait()
	assert args.err_code == err_canceled
	assert ch.len() == 1
	st := ch.stats()
	assert st.canceled_sends == 1
	assert st.offered == 2

	// 2. Parked receiver woken by close() returns clean EOS (ok == false)
	v, ok := ch.recv(mut bg)!
	assert ok && v == 1
	mut rctx, mut rcancel := bctx.with_cancel_bounded(mut bg, 8, 8)!
	defer {
		rcancel.close()
		rctx.destroy()
	}
	mut r_args := &ParkedWaiterArgs{
		ch:      ch.clone_handle()!
		ctx:     rctx
		entered: entered
		done:    done
	}
	defer {
		r_args.ch.destroy()
		unsafe { free(r_args) }
	}
	tr := spawn parked_receiver_worker(mut r_args)
	entered.wait()
	time.sleep(5 * time.millisecond)
	ch.close()
	done.wait()
	tr.wait()
	assert r_args.err_code == -1
}

struct MpmcWorkerArgs {
mut:
	ch    Channel[int]
	start int
	count int
	sum   i64
}

fn mpmc_producer(mut args MpmcWorkerArgs) {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	for i in 0 .. args.count {
		_ = args.ch.send(mut bg, args.start + i) or {
			errors.destroy_error(err)
			return
		}
	}
}

fn mpmc_consumer(mut args MpmcWorkerArgs) {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut s := i64(0)
	for {
		v, ok := args.ch.recv(mut bg) or {
			errors.destroy_error(err)
			break
		}
		if !ok {
			break
		}
		s += i64(v)
	}
	args.sum = s
}

fn test_channel_concurrent_mpmc_tsan() ! {
	mut ch := new_channel[int](ChannelConfig{
		capacity:     8
		backpressure: .block
	})!
	defer {
		ch.destroy()
	}
	mut p1 := &MpmcWorkerArgs{
		ch:    ch.clone_handle()!
		start: 1
		count: 200
	}
	mut p2 := &MpmcWorkerArgs{
		ch:    ch.clone_handle()!
		start: 201
		count: 200
	}
	mut c1 := &MpmcWorkerArgs{
		ch: ch.clone_handle()!
	}
	mut c2 := &MpmcWorkerArgs{
		ch: ch.clone_handle()!
	}
	defer {
		p1.ch.destroy()
		p2.ch.destroy()
		c1.ch.destroy()
		c2.ch.destroy()
		unsafe {
			free(p1)
			free(p2)
			free(c1)
			free(c2)
		}
	}
	tp1 := spawn mpmc_producer(mut p1)
	tp2 := spawn mpmc_producer(mut p2)
	tc1 := spawn mpmc_consumer(mut c1)
	tc2 := spawn mpmc_consumer(mut c2)
	tp1.wait()
	tp2.wait()
	ch.close()
	tc1.wait()
	tc2.wait()

	assert c1.sum + c2.sum == i64(400) * i64(401) / 2
	st := ch.stats()
	assert st.offered == 400
	assert st.enqueued == 400
	assert st.dequeued == 400
	assert st.current_len == 0
}

fn test_batch_and_partial_sink_writes() ! {
	mut bg := bctx.background()
	mut budget := resources.new_budget(resources.BudgetOptions{
		limits:            resources.Limits{
			soft: resources.finite_limit(64)
			hard: resources.finite_limit(64)
		}
		max_active_leases: 4
	})!
	mut b := new_batch_with_budget[int](BatchConfig{
		capacity:      4
		zero_on_clear: true
	}, mut budget)!
	b.push(10)!
	b.push(20)!
	b.push(30)!
	b.drop_front(1)!
	assert b.len() == 2
	assert b.at(0)! == 20 && b.at(1)! == 30
	v := b.view()!
	assert v.len() == 2
	b.destroy()
	budget.destroy()

	// Partial sink writes: 1, then 2
	mut src_data := [1, 2, 3]
	defer {
		unsafe { src_data.free() }
	}
	mut ssrc := new_slice_source[int](src_data, 10)!
	mut script1 := [1, 2]
	defer {
		unsafe { script1.free() }
	}
	mut vsink := VecSink{
		items:  []int{cap: 8}
		script: script1
	}
	defer {
		unsafe { vsink.items.free() }
	}
	mut pb := new_batch[int](BatchConfig{
		capacity: 4
	})!
	sink_ref := new_batch_sink_ref[int](vec_sink_write, voidptr(&vsink))!
	mut empty_stages := []StageRef[int]{}
	rep := run_batch_pipeline[int](mut bg, ssrc.as_source_ref(), empty_stages, mut pb,
		sink_ref, PipelineConfig[int]{
			max_items: resources.unlimited_limit()
		})!
	assert rep.reached_eof && rep.items_written == 3 && rep.batches_flushed == 1
	assert vsink.items.len == 3 && vsink.items[0] == 1 && vsink.items[1] == 2
		&& vsink.items[2] == 3

	// Sink returns 0 -> err_zero_progress, unwritten suffix preserved
	mut script0 := [0]
	defer {
		unsafe { script0.free() }
	}
	mut vsink0 := VecSink{
		items:  []int{cap: 4}
		script: script0
	}
	defer {
		unsafe { vsink0.items.free() }
	}
	pb.push(7)!
	pb.push(8)!
	sink0 := new_batch_sink_ref[int](vec_sink_write, voidptr(&vsink0))!
	if _, _ := flush_batch_to_sink(mut bg, mut pb, sink0) {
		assert false
	} else {
		assert errors.code_of(err) == err_zero_progress
		errors.destroy_error(err)
	}
	assert pb.len() == 2 && pb.at(0)! == 7 && pb.at(1)! == 8

	// Sink returns 1 then fails on call 2 -> unwritten suffix [8] preserved
	mut script_err := [1]
	defer {
		unsafe { script_err.free() }
	}
	mut vsink_err := VecSink{
		items:      []int{cap: 4}
		script:     script_err
		fail_after: 2
	}
	defer {
		unsafe { vsink_err.items.free() }
	}
	sink_err := new_batch_sink_ref[int](vec_sink_write, voidptr(&vsink_err))!
	if _, _ := flush_batch_to_sink(mut bg, mut pb, sink_err) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert pb.len() == 1 && pb.at(0)! == 8
	pb.destroy()
	bg.destroy()
}

fn test_heap_owning_drop_fn_and_pump_drain() ! {
	mut bg := bctx.background()
	mut dropped := 0
	mut src_st := HeapSrcState{
		limit: 6
	}
	src := new_source_ref[HeapItem](heap_src_next, voidptr(&src_st))!
	stg := new_stage_ref[HeapItem](heap_filter_even, unsafe { nil })!
	mut stgs := [stg]
	defer {
		unsafe { stgs.free() }
	}
	mut ch := new_channel[HeapItem](ChannelConfig{
		capacity:     1
		backpressure: .drop_oldest
	})!
	prep := pump_to_channel[HeapItem](mut bg, src, stgs, mut ch, PumpConfig[HeapItem]{
		max_items:      resources.unlimited_limit()
		close_on_eof:   true
		drop_fn:        destroy_heap_item
		drop_user_data: voidptr(&dropped)
	})!
	assert prep.reached_eof && prep.items_read == 6 && prep.items_filtered == 3
	assert prep.dropped_oldest == 2 && dropped == 5

	mut sink_st := HeapSinkState{
		dropped: &dropped
	}
	mut b := new_batch[HeapItem](BatchConfig{
		capacity: 2
	})!
	sink := new_batch_sink_ref[HeapItem](heap_sink_write, voidptr(&sink_st))!
	drep := drain_channel_to_sink[HeapItem](mut bg, mut ch, mut b, sink, DrainConfig{
		max_batches: resources.unlimited_limit()
	})!
	assert drep.reached_eof && drep.items_received == 1 && drep.items_written == 1
	assert dropped == 6
	b.destroy()
	ch.destroy()
	bg.destroy()
}

fn test_checkpoint_store_headroom_delivery_compact_file_reopen() ! {
	mut bg := bctx.background()

	// Exact vs 1-byte-short max_total_bytes
	min_b := min_checkpoint_store_bytes(4, 16)!
	assert min_b == 184 + 3 * (38 + 4 + 16)
	if mut bad := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'pipe'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: min_b - 1
	}) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut exact := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'pipe'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: min_b
	})!
	// Cold start latest() returns false
	_, has_init := exact.latest()!
	assert !has_init
	assert exact.compact()! == 0

	max_state := [u8(1), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
	defer {
		unsafe { max_state.free() }
	}
	_ = exact.save(&bg, 1, 10, 0, false, max_state)!
	_ = exact.compact()!
	exact.destroy()

	// run_checkpointed_batch under .at_most_once forces sync() BEFORE sink.write
	tmp_dir := os.temp_dir()
	fpath := tmp_dir + '/flow_test_ckpt_at_most_once.jrnl'
	defer {
		unsafe {
			tmp_dir.free()
			fpath.free()
		}
	}
	if os.exists(fpath) {
		os.rm(fpath) or { errors.destroy_error(err) }
	}
	mut fstore := open_checkpoint_store_file(fpath, CheckpointStoreConfig{
		pipeline_id:     'amo'
		delivery:        .at_most_once
		durability:      .buffered_write
		recovery:        .strict_fail
		max_state_bytes: 64
		max_total_bytes: 4096
	})!
	mut b := new_batch[int](BatchConfig{
		capacity: 4
	})!
	b.push(11)!
	b.push(22)!
	mut vsink := VecSink{
		items:     []int{cap: 4}
		store_ref: &fstore
	}
	defer {
		unsafe { vsink.items.free() }
	}
	sink := new_batch_sink_ref[int](vec_sink_write, voidptr(&vsink))!
	st_aa := [u8(0xaa)]
	defer {
		unsafe { st_aa.free() }
	}
	meta := run_checkpointed_batch[int](mut bg, mut b, sink, mut fstore, 1, 2, 1000, true,
		st_aa)!
	assert meta.synced && vsink.saw_synced && vsink.items.len == 2 && vsink.items[0] == 11
		&& vsink.items[1] == 22
	b.destroy()

	// Save another, compact, close, reopen file
	st_bb := [u8(0xbb)]
	defer {
		unsafe { st_bb.free() }
	}
	_ = fstore.save(&bg, 2, 4, 2000, true, st_bb)!
	_ = fstore.compact()!
	fstore.close()!
	fstore.destroy()

	mut fstore2 := open_checkpoint_store_file(fpath, CheckpointStoreConfig{
		pipeline_id:     'amo'
		delivery:        .at_most_once
		durability:      .buffered_write
		recovery:        .strict_fail
		max_state_bytes: 64
		max_total_bytes: 4096
	})!
	mut ck, ok_ck := fstore2.latest()!
	assert ok_ck && ck.epoch() == 2 && ck.source_offset() == 4 && ck.has_watermark()
		&& ck.watermark_ns() == 2000
	ck.destroy()

	// byteio export
	mut mw := MemWriter{
		buf: []u8{cap: int(fstore2.size_bytes())}
	}
	wref := byteio.new_writer_ref(mem_writer_fn, voidptr(&mw))!
	exported := fstore2.export_to(&bg, wref)!
	assert exported == fstore2.size_bytes()
	assert mw.buf.len == int(exported)
	unsafe { mw.buf.free() }
	fstore2.destroy()
	bg.destroy()
	if os.exists(fpath) {
		os.rm(fpath) or { errors.destroy_error(err) }
	}
}

fn checkpoint_write_code_collision(_ voidptr, _ []u8) !int {
	return errors.new_literal(40108, .invalid_input, 'writer buffer too small')
}

fn checkpoint_write_then_cancel(user_data voidptr, _ []u8) !int {
	mut cancel := unsafe { &bctx.Cancel(user_data) }
	cancel.cancel()
	// A partial write makes journal export recheck the context.
	return 1
}

fn test_checkpoint_export_preserves_writer_error_and_maps_journal_cancellation() ! {
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	mut store := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'export'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: 4096
	})!
	defer {
		store.destroy()
	}
	bad_writer := byteio.new_writer_ref(checkpoint_write_code_collision, unsafe { nil })!
	if _ := store.export_to(&ctx, bad_writer) {
		assert false
	} else {
		code := err.code()
		category := errors.category_of(err)
		message_matches := err.msg() == 'writer buffer too small'
		errors.destroy_error(err)
		assert code == 40108
		assert category == .invalid_input
		assert message_matches
	}

	mut canceled_ctx, mut cancel := bctx.with_cancel_bounded(mut ctx, 8, 8)!
	defer {
		cancel.close()
		canceled_ctx.destroy()
	}
	cancel_writer := byteio.new_writer_ref(checkpoint_write_then_cancel, voidptr(&cancel))!
	if _ := store.export_to(&canceled_ctx, cancel_writer) {
		assert false
	} else {
		code := err.code()
		category := errors.category_of(err)
		errors.destroy_error(err)
		assert code == err_canceled
		assert category == .canceled
	}
}

fn test_interrupted_compact_recovery() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	cfg := CheckpointStoreConfig{
		pipeline_id:     'icomp'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 32
		max_total_bytes: 4096
	}
	mut st := open_checkpoint_store_memory(cfg)!
	defer {
		st.destroy()
	}
	s1 := [u8(1), 2]
	s2 := [u8(3), 4]
	s3 := [u8(5), 6]
	defer {
		unsafe {
			s1.free()
			s2.free()
			s3.free()
		}
	}
	_ = st.save(&bg, 1, 10, 100, true, s1)!
	_ = st.save(&bg, 2, 20, 200, true, s2)!

	// Simulate interrupted compact(): write JSNP snapshot of epoch 2 WITHOUT calling compact_before
	snap_payload := encode_fckp('icomp', .at_least_once, 2, 20, 200, true, s2)
	mut snap := st.j.snapshot(snap_payload)!
	snap.destroy()
	unsafe { snap_payload.free() }

	raw_len := int(st.size_bytes())
	mut raw := []u8{len: raw_len, cap: raw_len}
	defer {
		unsafe { raw.free() }
	}
	_ = st.copy_raw_bytes_into(mut raw)!

	mut st2 := open_checkpoint_store_memory_from_bytes(raw, cfg)!
	defer {
		st2.destroy()
	}
	mut ck2, ok2 := st2.latest()!
	assert ok2 && ck2.epoch() == 2 && ck2.source_offset() == 20
	ck2.destroy()

	_ = st2.save(&bg, 3, 30, 300, true, s3)!
	_ = st2.compact()!
	raw2_len := int(st2.size_bytes())

	// Exact minimum steady-state interrupted compact():
	// compacted baseline (ep 1, 16B) + max-state save (ep 2, 16B) + snapshot marker WITHOUT compact_before
	min_ex := min_checkpoint_store_bytes(4, 16)!
	cfg_ex := CheckpointStoreConfig{
		pipeline_id:     'minc'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: min_ex
	}
	mut st_ex := open_checkpoint_store_memory(cfg_ex)!
	defer {
		st_ex.destroy()
	}
	st16_a := [u8(1), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
	st16_b := [u8(21), 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36]
	st16_c := [u8(41), 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56]
	defer {
		unsafe {
			st16_a.free()
			st16_b.free()
			st16_c.free()
		}
	}
	_ = st_ex.save(&bg, 1, 10, 0, false, st16_a)!
	_ = st_ex.compact()!
	_ = st_ex.save(&bg, 2, 20, 0, false, st16_b)!
	snap_ex_p := encode_fckp('minc', .at_least_once, 2, 20, 0, false, st16_b)
	mut snap_ex := st_ex.j.snapshot(snap_ex_p)!
	snap_ex.destroy()
	unsafe { snap_ex_p.free() }
	assert st_ex.size_bytes() == min_ex
	mut raw_ex := []u8{len: int(st_ex.size_bytes()), cap: int(st_ex.size_bytes())}
	defer {
		unsafe { raw_ex.free() }
	}
	_ = st_ex.copy_raw_bytes_into(mut raw_ex)!
	mut st_ex2 := open_checkpoint_store_memory_from_bytes(raw_ex, cfg_ex)!
	defer {
		st_ex2.destroy()
	}
	// Reopen finished compaction automatically, so next max-state save + compact MUST succeed!
	_ = st_ex2.save(&bg, 3, 30, 0, false, st16_c)!
	_ = st_ex2.compact()!
	mut ck_ex, has_ex := st_ex2.latest()!
	assert has_ex && ck_ex.epoch() == 3 && ck_ex.state_view().len == 16 && ck_ex.state_view()[0] == 41
	ck_ex.destroy()

	// Contradictory snapshot state bytes at rec_seq == snap_seq must fail closed (err_corrupt_checkpoint)
	mut st_bad := open_checkpoint_store_memory(cfg)!
	defer {
		st_bad.destroy()
	}
	_ = st_bad.save(&bg, 1, 10, 100, true, s1)!
	bad_snap_p := encode_fckp('icomp', .at_least_once, 1, 10, 100, true, s2) // mismatched state bytes!
	mut bad_snap := st_bad.j.snapshot(bad_snap_p)!
	bad_snap.destroy()
	unsafe { bad_snap_p.free() }
	mut raw_bad := []u8{len: int(st_bad.size_bytes()), cap: int(st_bad.size_bytes())}
	defer {
		unsafe { raw_bad.free() }
	}
	_ = st_bad.copy_raw_bytes_into(mut raw_bad)!
	if mut z_bad := open_checkpoint_store_memory_from_bytes(raw_bad, cfg) {
		z_bad.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_corrupt_checkpoint
	}

	// Contradictory snapshot delivery vs record delivery at snap_seq must fail closed with err_corrupt_checkpoint (50010),
	// distinct from consistent journal opened with wrong delivery config (50012).
	mut st_del := open_checkpoint_store_memory(cfg)!
	defer {
		st_del.destroy()
	}
	_ = st_del.save(&bg, 1, 10, 100, true, s1)!
	bad_del_p := encode_fckp('icomp', .at_most_once, 1, 10, 100, true, s1)
	mut bad_del_snap := st_del.j.snapshot(bad_del_p)!
	bad_del_snap.destroy()
	unsafe { bad_del_p.free() }
	mut raw_del := []u8{len: int(st_del.size_bytes()), cap: int(st_del.size_bytes())}
	defer {
		unsafe { raw_del.free() }
	}
	_ = st_del.copy_raw_bytes_into(mut raw_del)!
	cfg_amo := CheckpointStoreConfig{
		pipeline_id:     'icomp'
		delivery:        .at_most_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 32
		max_total_bytes: 4096
	}
	if mut z_del := open_checkpoint_store_memory_from_bytes(raw_del, cfg_amo) {
		z_del.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_corrupt_checkpoint
	}

	// run_checkpointed_batch under .at_most_once with batch.seq() == max_u64 fails BEFORE save()
	mut st_ov := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'ov'
		delivery:        .at_most_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: 4096
	})!
	defer {
		st_ov.destroy()
	}
	mut b_ov := new_batch[int](BatchConfig{
		capacity: 2
	})!
	defer {
		b_ov.destroy()
	}
	b_ov.push(77)!
	b_ov.set_seq(max_u64)!
	mut ov_sink_st := VecSink{
		items: []int{cap: 4}
	}
	defer {
		unsafe { ov_sink_st.items.free() }
	}
	ov_sink := new_batch_sink_ref[int](vec_sink_write, voidptr(&ov_sink_st))!
	if _ := run_checkpointed_batch[int](mut bg, mut b_ov, ov_sink, mut st_ov, 1, 1, 0, false, s1) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_overflow
	}
	assert st_ov.last_epoch() == 0
	assert ov_sink_st.calls == 0
	assert b_ov.len() == 1 && b_ov.at(0)! == 77
	mut raw2 := []u8{len: raw2_len, cap: raw2_len}
	defer {
		unsafe { raw2.free() }
	}
	_ = st2.copy_raw_bytes_into(mut raw2)!

	mut st3 := open_checkpoint_store_memory_from_bytes(raw2, cfg)!
	defer {
		st3.destroy()
	}
	mut ck3, ok3 := st3.latest()!
	assert ok3 && ck3.epoch() == 3 && ck3.source_offset() == 30
	ck3.destroy()
}

fn test_pipeline_and_drain_sink_error_retry_preserves_batch() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	// 1. run_batch_pipeline: [fail, succeed] on capacity-2 batch
	mut src1 := [1, 2, 3, 4]
	defer {
		unsafe { src1.free() }
	}
	mut ssrc1 := new_slice_source[int](src1, 0)!
	mut b1 := new_batch[int](BatchConfig{
		capacity: 2
	})!
	defer {
		b1.destroy()
	}
	mut vs1 := VecSink{
		items:      []int{cap: 8}
		fail_after: 1
	}
	defer {
		unsafe { vs1.items.free() }
	}
	sink1 := new_batch_sink_ref[int](vec_sink_write, voidptr(&vs1))!
	mut empty_stgs := []StageRef[int]{}
	if _ := run_batch_pipeline[int](mut bg, ssrc1.as_source_ref(), empty_stgs, mut b1,
		sink1, PipelineConfig[int]{
			max_items: resources.unlimited_limit()
		}) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert b1.len() == 2 && b1.at(0)! == 1 && b1.at(1)! == 2
	vs1.fail_after = 0
	rep1 := run_batch_pipeline[int](mut bg, ssrc1.as_source_ref(), empty_stgs, mut b1,
		sink1, PipelineConfig[int]{
			max_items: resources.unlimited_limit()
		})!
	assert rep1.reached_eof && vs1.items.len == 4
	for i in 0 .. 4 {
		assert vs1.items[i] == i + 1
	}

	// 2. run_batch_pipeline: [wrote 1, fail, succeed] on capacity-2 batch
	mut src2 := [10, 20, 30]
	defer {
		unsafe { src2.free() }
	}
	mut ssrc2 := new_slice_source[int](src2, 0)!
	mut b2 := new_batch[int](BatchConfig{
		capacity: 2
	})!
	defer {
		b2.destroy()
	}
	mut sc2 := [1]
	defer {
		unsafe { sc2.free() }
	}
	mut vs2 := VecSink{
		items:      []int{cap: 8}
		script:     sc2
		fail_after: 2
	}
	defer {
		unsafe { vs2.items.free() }
	}
	sink2 := new_batch_sink_ref[int](vec_sink_write, voidptr(&vs2))!
	if _ := run_batch_pipeline[int](mut bg, ssrc2.as_source_ref(), empty_stgs, mut b2,
		sink2, PipelineConfig[int]{
			max_items: resources.unlimited_limit()
		}) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert b2.len() == 1 && b2.at(0)! == 20
	vs2.fail_after = 0
	rep2 := run_batch_pipeline[int](mut bg, ssrc2.as_source_ref(), empty_stgs, mut b2,
		sink2, PipelineConfig[int]{
			max_items: resources.unlimited_limit()
		})!
	assert rep2.reached_eof && vs2.items.len == 3
	assert vs2.items[0] == 10 && vs2.items[1] == 20 && vs2.items[2] == 30

	// 3. drain_channel_to_sink: [fail, succeed] and [wrote 1, fail, succeed] on capacity-2 batch
	for mode in 0 .. 2 {
		mut ch := new_channel[int](ChannelConfig{
			capacity:     4
			backpressure: .fail_fast
		})!
		_ = ch.send(mut bg, 100)!
		_ = ch.send(mut bg, 200)!
		ch.close()
		mut bd := new_batch[int](BatchConfig{
			capacity: 2
		})!
		mut scd := if mode == 0 { []int{} } else { [1] }
		mut vsd := VecSink{
			items:      []int{cap: 4}
			script:     scd
			fail_after: if mode == 0 { 1 } else { 2 }
		}
		sinkd := new_batch_sink_ref[int](vec_sink_write, voidptr(&vsd))!
		if _ := drain_channel_to_sink[int](mut bg, mut ch, mut bd, sinkd, DrainConfig{
			max_batches: resources.unlimited_limit()
		}) {
			assert false
		} else {
			assert errors.code_of(err) == err_io_failed
			errors.destroy_error(err)
		}
		vsd.fail_after = 0
		drep := drain_channel_to_sink[int](mut bg, mut ch, mut bd, sinkd, DrainConfig{
			max_batches: resources.unlimited_limit()
		})!
		assert drep.reached_eof && vsd.items.len == 2 && vsd.items[0] == 100
			&& vsd.items[1] == 200
		unsafe {
			scd.free()
			vsd.items.free()
		}
		bd.destroy()
		ch.destroy()
	}
}

fn test_at_least_once_checkpointed_batch_and_preflight() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut store := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'alo'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 32
		max_total_bytes: 4096
	})!
	defer {
		store.destroy()
	}

	// Partial write [1] then fail -> err_io_failed, last_epoch == 0, latest() false, suffix retained
	mut b := new_batch[int](BatchConfig{
		capacity: 4
	})!
	defer {
		b.destroy()
	}
	b.push(10)!
	b.push(20)!
	mut sc := [1]
	defer {
		unsafe { sc.free() }
	}
	mut vs := VecSink{
		items:      []int{cap: 4}
		script:     sc
		fail_after: 2
		store_ref:  &store
	}
	defer {
		unsafe { vs.items.free() }
	}
	sink := new_batch_sink_ref[int](vec_sink_write, voidptr(&vs))!
	st1 := [u8(1)]
	defer {
		unsafe { st1.free() }
	}
	if _ := run_checkpointed_batch[int](mut bg, mut b, sink, mut store, 1, 2, 0, false,
		st1) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert store.last_epoch() == 0
	_, has_ckpt := store.latest()!
	assert !has_ckpt
	assert b.len() == 1 && b.at(0)! == 20

	// Retry remaining suffix -> succeeds; sink saw store.last_epoch() == 0 during write
	vs.fail_after = 0
	meta := run_checkpointed_batch[int](mut bg, mut b, sink, mut store, 1, 2, 0, false,
		st1)!
	assert meta.epoch == 1 && !vs.saw_synced && store.last_epoch() == 1
	assert vs.items.len == 2 && vs.items[0] == 10 && vs.items[1] == 20

	// Preflight invalid epoch (re-submitting epoch 1) -> err_checkpoint_conflict with 0 sink writes
	calls_before := vs.calls
	b.push(30)!
	if _ := run_checkpointed_batch[int](mut bg, mut b, sink, mut store, 1, 3, 0, false,
		st1) {
		assert false
	} else {
		assert errors.code_of(err) == err_checkpoint_conflict
		errors.destroy_error(err)
	}
	assert vs.calls == calls_before
}

fn test_sync_failure_fences_checkpoint_store() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	tmp_dir := os.temp_dir()
	fpath := tmp_dir + '/flow_test_sync_fence.jrnl'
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
	mut store := open_checkpoint_store_file(fpath, CheckpointStoreConfig{
		pipeline_id:     'fence'
		delivery:        .at_most_once
		durability:      .buffered_write
		recovery:        .strict_fail
		max_state_bytes: 32
		max_total_bytes: 4096
	})!
	defer {
		store.destroy()
	}
	store.j.set_fault(pages.FaultSpec{
		kind:     .io_sync_error
		lifetime: .one_shot
	})!

	mut b := new_batch[int](BatchConfig{
		capacity: 2
	})!
	defer {
		b.destroy()
	}
	b.push(42)!
	mut vs := VecSink{
		items: []int{cap: 2}
	}
	defer {
		unsafe { vs.items.free() }
	}
	sink := new_batch_sink_ref[int](vec_sink_write, voidptr(&vs))!
	st1 := [u8(0xaa)]
	defer {
		unsafe { st1.free() }
	}
	if _ := run_checkpointed_batch[int](mut bg, mut b, sink, mut store, 1, 1, 0, false,
		st1) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	assert vs.calls == 0

	// Subsequent save() must fail with err_io_failed because store is fenced
	if _ := store.save(&bg, 2, 2, 0, false, st1) {
		assert false
	} else {
		assert errors.code_of(err) == err_io_failed
		errors.destroy_error(err)
	}
	store.close()!
}

fn test_steady_state_min_bytes_and_validation_edges() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	min_b := min_checkpoint_store_bytes(4, 16)!
	mut exact := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'pipe'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: min_b
	})!
	defer {
		exact.destroy()
	}

	s16 := [u8(1), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
	s17 := [u8(1), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17]
	defer {
		unsafe {
			s16.free()
			s17.free()
		}
	}

	_ = exact.save(&bg, 1, 10, 0, false, s16)!
	_ = exact.save(&bg, 2, 20, 0, false, s16)!
	// 3rd max-state save without compact fails err_limit_exceeded leaving last_epoch == 2
	if _ := exact.save(&bg, 3, 30, 0, false, s16) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert exact.last_epoch() == 2
	_ = exact.compact()!
	// Steady-state save + compact + save cycles fit inside min_checkpoint_store_bytes
	_ = exact.save(&bg, 3, 30, 0, false, s16)!
	_ = exact.compact()!
	_ = exact.save(&bg, 4, 40, -500, true, s16)!

	// 17-byte state > max_state_bytes -> err_limit_exceeded
	if _ := exact.save(&bg, 5, 50, 0, false, s17) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	// has_watermark == false with non-zero watermark_ns -> err_invalid_input
	if _ := exact.save(&bg, 5, 50, 123, false, s16) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}

	// Compact + reopen preserves negative watermark, monotonic checks, and delivery mismatch
	_ = exact.compact()!
	raw_len := int(exact.size_bytes())
	mut raw := []u8{len: raw_len, cap: raw_len}
	defer {
		unsafe { raw.free() }
	}
	_ = exact.copy_raw_bytes_into(mut raw)!

	mut re := open_checkpoint_store_memory_from_bytes(raw, CheckpointStoreConfig{
		pipeline_id:     'pipe'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: min_b
	})!
	defer {
		re.destroy()
	}
	mut ck, ok_ck := re.latest()!
	assert ok_ck && ck.epoch() == 4 && ck.has_watermark() && ck.watermark_ns() == -500
	ck.destroy()

	if _ := re.save(&bg, 4, 45, 0, false, s16) {
		assert false
	} else {
		assert errors.code_of(err) == err_checkpoint_conflict
		errors.destroy_error(err)
	}
	if _ := re.save(&bg, 5, 39, 0, false, s16) {
		assert false
	} else {
		assert errors.code_of(err) == err_checkpoint_conflict
		errors.destroy_error(err)
	}

	// Delivery mismatch on reopen
	if mut bad_deliv := open_checkpoint_store_memory_from_bytes(raw, CheckpointStoreConfig{
		pipeline_id:     'pipe'
		delivery:        .at_most_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: min_b
	}) {
		bad_deliv.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_checkpoint_conflict
		errors.destroy_error(err)
	}

	// max_total_bytes > u64(max_int) rejected
	if mut bad_max := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'pipe'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 16
		max_total_bytes: u64(max_int) + 1
	}) {
		bad_max.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}

struct WaiterTestArgs {
mut:
	ch       Channel[int]
	ctx      bctx.Context
	val      int
	done     &sync.Semaphore = unsafe { nil }
	err_code int
}

fn waiter_send_worker(mut a WaiterTestArgs) {
	if _ := a.ch.send(mut a.ctx, a.val) {
		a.err_code = 0
	} else {
		a.err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	a.done.post()
}

fn waiter_recv_worker(mut a WaiterTestArgs) {
	if v, has := a.ch.recv(mut a.ctx) {
		a.val = if has { v } else { -1 }
		a.err_code = 0
	} else {
		a.err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	a.done.post()
}

fn test_channel_waiter_cancellation_deadline_and_accounting() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	// 1. Pre-canceled send
	mut ch1 := new_channel[int](ChannelConfig{
		capacity:     1
		backpressure: .block
	})!
	defer {
		ch1.destroy()
	}
	mut cctx1, mut cancel1 := bctx.with_cancel_bounded(mut bg, 8, 8)!
	cancel1.cancel()
	if _ := ch1.send(mut cctx1, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	st1 := ch1.stats()
	assert st1.offered == 1 && st1.canceled_sends == 1 && st1.enqueued == 0
	cancel1.close()
	cctx1.destroy()

	// 2. Parked sender woken by close()
	_ = ch1.send(mut bg, 10)!
	mut d2 := sync.new_semaphore()
	mut a2 := &WaiterTestArgs{
		ch:   ch1.clone_handle()!
		ctx:  bg
		val:  20
		done: d2
	}
	t2 := spawn waiter_send_worker(mut a2)
	mut parked2 := false
	for _ in 0 .. 200 {
		if ch1.stats().blocked_sends == 1 {
			parked2 = true
			break
		}
		time.sleep(1 * time.millisecond)
	}
	assert parked2
	ch1.close()
	d2.wait()
	t2.wait()
	assert a2.err_code == err_closed
	st2 := ch1.stats()
	assert st2.closed_sends == 1 && st2.blocked_sends == 1
	a2.ch.destroy()
	d2.destroy()
	unsafe {
		free(d2)
		free(a2)
	}

	// 3. True 2-waiter handoff: park 2 senders, pop 1 while canceling sender 1 -> sender 2 completes
	mut ch3 := new_channel[int](ChannelConfig{
		capacity:     1
		backpressure: .block
	})!
	defer {
		ch3.destroy()
	}
	_ = ch3.send(mut bg, 1)!
	mut cctx3_1, mut cancel3_1 := bctx.with_cancel_bounded(mut bg, 8, 8)!
	mut d3_1 := sync.new_semaphore()
	mut d3_2 := sync.new_semaphore()
	mut a3_1 := &WaiterTestArgs{
		ch:   ch3.clone_handle()!
		ctx:  cctx3_1
		val:  111
		done: d3_1
	}
	mut a3_2 := &WaiterTestArgs{
		ch:   ch3.clone_handle()!
		ctx:  bg
		val:  222
		done: d3_2
	}
	t3_1 := spawn waiter_send_worker(mut a3_1)
	mut parked3_1 := false
	for _ in 0 .. 300 {
		if ch3.stats().blocked_sends == 1 {
			parked3_1 = true
			break
		}
		time.sleep(1 * time.millisecond)
	}
	assert parked3_1
	t3_2 := spawn waiter_send_worker(mut a3_2)
	mut parked3_2 := false
	for _ in 0 .. 300 {
		if ch3.stats().blocked_sends == 2 {
			parked3_2 = true
			break
		}
		time.sleep(1 * time.millisecond)
	}
	assert parked3_2
	cancel3_1.cancel()
	v_pop, has_pop := ch3.recv(mut bg)!
	assert has_pop && v_pop == 1
	assert d3_1.timed_wait(500 * time.millisecond)
	assert d3_2.timed_wait(500 * time.millisecond)
	t3_1.wait()
	t3_2.wait()
	assert a3_1.err_code == err_canceled
	assert a3_2.err_code == 0
	v_pop2, has_pop2 := ch3.recv(mut bg)!
	assert has_pop2 && v_pop2 == 222
	cancel3_1.close()
	cctx3_1.destroy()
	a3_1.ch.destroy()
	a3_2.ch.destroy()
	d3_1.destroy()
	d3_2.destroy()
	unsafe {
		free(d3_1)
		free(d3_2)
		free(a3_1)
		free(a3_2)
	}

	// 4. Parked recv canceled -> err_canceled
	mut ch4 := new_channel[int](ChannelConfig{
		capacity:     1
		backpressure: .block
	})!
	defer {
		ch4.destroy()
	}
	mut cctx4, mut cancel4 := bctx.with_cancel_bounded(mut bg, 8, 8)!
	mut d4 := sync.new_semaphore()
	mut a4 := &WaiterTestArgs{
		ch:   ch4.clone_handle()!
		ctx:  cctx4
		done: d4
	}
	t4 := spawn waiter_recv_worker(mut a4)
	time.sleep(10 * time.millisecond)
	cancel4.cancel()
	d4.wait()
	t4.wait()
	assert a4.err_code == err_canceled
	cancel4.close()
	cctx4.destroy()
	a4.ch.destroy()
	d4.destroy()
	unsafe {
		free(d4)
		free(a4)
	}

	// 5. Blocking send with short with_timeout deadline on full channel -> err_deadline_exceeded
	_ = ch4.send(mut bg, 9)!
	mut tctx5, mut tcancel5 := bctx.with_timeout(mut bg, 15 * time.millisecond, bctx.ContextOptions{
		max_callbacks: 8
		max_children:  8
	})!
	if _ := ch4.send(mut tctx5, 10) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}
	tcancel5.close()
	tctx5.destroy()

	// 6. err_context_callbacks_full does NOT inflate blocked_sends
	mut ch6 := new_channel[int](ChannelConfig{
		capacity:     1
		backpressure: .block
	})!
	defer {
		ch6.destroy()
	}
	_ = ch6.send(mut bg, 1)!
	mut cctx6, mut cancel6 := bctx.with_cancel_bounded(mut bg, 1, 1)!
	mut d6 := sync.new_semaphore()
	mut a6 := &WaiterTestArgs{
		ch:   ch6.clone_handle()!
		ctx:  cctx6
		done: d6
	}
	// Fill the 1 callback slot with a dummy recv waiter or direct on_cancel
	mut dummy_reg := cctx6.on_cancel(channel_cancel_wake_cb, unsafe { nil })!
	if _ := ch6.send(mut cctx6, 2) {
		assert false
	} else {
		assert errors.code_of(err) == err_context_callbacks_full
		errors.destroy_error(err)
	}
	assert ch6.stats().blocked_sends == 0
	dummy_reg.close()
	cancel6.close()
	cctx6.destroy()
	a6.ch.destroy()
	d6.destroy()
	unsafe {
		free(d6)
		free(a6)
	}
}

fn heap_replace_stage(mut _ bctx.Context, item HeapItem, user_data voidptr) !(HeapItem, bool) {
	new_item := new_heap_item(item.id * 10)
	destroy_heap_item(item, user_data)
	return new_item, true
}

fn heap_fail_on_three_stage(mut _ bctx.Context, item HeapItem, _ voidptr) !(HeapItem, bool) {
	if item.id == 3 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'heap boom on 3')
	}
	return item, true
}

fn test_stage_errors_drop_fn_limits_and_batch_edges() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	// 1. stage_fail_on_three + HeapItem DropFn exact drop count
	mut dropped := 0
	mut hsrc_st := HeapSrcState{
		limit: 5
	}
	hsrc := new_source_ref[HeapItem](heap_src_next, voidptr(&hsrc_st))!
	hstg := new_stage_ref[HeapItem](heap_fail_on_three_stage, unsafe { nil })!
	mut hb := new_batch[HeapItem](BatchConfig{
		capacity: 4
	})!
	defer {
		hb.destroy()
	}
	mut hsink_st := HeapSinkState{
		dropped: &dropped
	}
	hsink := new_batch_sink_ref[HeapItem](heap_sink_write, voidptr(&hsink_st))!
	mut hstgs := [hstg]
	defer {
		unsafe { hstgs.free() }
	}
	if _ := run_batch_pipeline[HeapItem](mut bg, hsrc, hstgs, mut hb, hsink, PipelineConfig[HeapItem]{
		max_items:      resources.unlimited_limit()
		drop_fn:        destroy_heap_item
		drop_user_data: voidptr(&dropped)
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	// Item 3 was dropped by DropFn; items 1 & 2 remain in hb -> destroy them manually before hb.destroy()
	assert dropped == 1 && hb.len() == 2
	for i in 0 .. hb.len() {
		destroy_heap_item(hb.at(i)!, voidptr(&dropped))
	}
	hb.clear()
	assert dropped == 3

	// 2. Replacing StageFn frees old heap input; DropFn on run_batch_pipeline filter
	mut drop_rep := 0
	mut hsrc_st2 := HeapSrcState{
		limit: 4
	}
	hsrc2 := new_source_ref[HeapItem](heap_src_next, voidptr(&hsrc_st2))!
	rep_stg := new_stage_ref[HeapItem](heap_replace_stage, voidptr(&drop_rep))!
	flt_stg := new_stage_ref[HeapItem](heap_filter_even, unsafe { nil })!
	mut stgs2 := [flt_stg, rep_stg]
	defer {
		unsafe { stgs2.free() }
	}
	mut hsink_st2 := HeapSinkState{
		dropped: &drop_rep
	}
	hsink2 := new_batch_sink_ref[HeapItem](heap_sink_write, voidptr(&hsink_st2))!
	rep2 := run_batch_pipeline[HeapItem](mut bg, hsrc2, stgs2, mut hb, hsink2, PipelineConfig[HeapItem]{
		max_items:      resources.unlimited_limit()
		drop_fn:        destroy_heap_item
		drop_user_data: voidptr(&drop_rep)
	})!
	assert rep2.reached_eof && rep2.items_filtered == 2 && rep2.items_written == 2
	// 2 filtered + 2 replaced + 2 written = 6 total heap items freed
	assert drop_rep == 6

	// 3. pump_to_channel DropFn with .drop_newest and .fail_fast
	mut pols := [BackpressurePolicy.drop_newest, .fail_fast]
	defer {
		unsafe { pols.free() }
	}
	for pol in pols {
		mut p_drop := 0
		mut p_st := HeapSrcState{
			limit: 3
		}
		p_src := new_source_ref[HeapItem](heap_src_next, voidptr(&p_st))!
		mut p_ch := new_channel[HeapItem](ChannelConfig{
			capacity:     1
			backpressure: pol
		})!
		defer {
			p_ch.destroy()
		}
		mut empty_hstgs := []StageRef[HeapItem]{}
		if pol == .drop_newest {
			prep := pump_to_channel[HeapItem](mut bg, p_src, empty_hstgs, mut p_ch,
				PumpConfig[HeapItem]{
					max_items:      resources.unlimited_limit()
					close_on_eof:   true
					drop_fn:        destroy_heap_item
					drop_user_data: voidptr(&p_drop)
				})!
			assert prep.dropped_newest == 2 && p_drop == 2
			it, ok_it := p_ch.recv(mut bg)!
			assert ok_it && it.id == 1
			destroy_heap_item(it, voidptr(&p_drop))
			assert p_drop == 3
		} else {
			if _ := pump_to_channel[HeapItem](mut bg, p_src, empty_hstgs, mut p_ch, PumpConfig[HeapItem]{
				max_items:      resources.unlimited_limit()
				close_on_eof:   true
				drop_fn:        destroy_heap_item
				drop_user_data: voidptr(&p_drop)
			}) {
				assert false
			} else {
				assert errors.code_of(err) == err_full
				errors.destroy_error(err)
			}
			assert p_drop == 1
			it, ok_it := p_ch.recv(mut bg)!
			assert ok_it && it.id == 1
			destroy_heap_item(it, voidptr(&p_drop))
			assert p_drop == 2
		}
	}
}

fn test_pipeline_limits_and_batch_edges() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	// 4. max_items = finite_limit(2) over 5 items
	mut arr5 := [1, 2, 3, 4, 5]
	defer {
		unsafe { arr5.free() }
	}
	mut ssrc5 := new_slice_source[int](arr5, 100)!
	mut b5 := new_batch[int](BatchConfig{
		capacity: 4
	})!
	defer {
		b5.destroy()
	}
	mut vs5 := VecSink{
		items: []int{cap: 5}
	}
	defer {
		unsafe { vs5.items.free() }
	}
	sink5 := new_batch_sink_ref[int](vec_sink_write, voidptr(&vs5))!
	mut empty_int_stgs := []StageRef[int]{}
	rep5 := run_batch_pipeline[int](mut bg, ssrc5.as_source_ref(), empty_int_stgs, mut b5,
		sink5, PipelineConfig[int]{
			max_items: resources.finite_limit(2)
		})!
	assert rep5.items_read == 2 && !rep5.reached_eof && ssrc5.remaining() == 3

	// 5. max_batches = finite_limit(1) with partial sink writes -> batches_flushed == 1
	mut ch_mb := new_channel[int](ChannelConfig{
		capacity:     4
		backpressure: .fail_fast
	})!
	defer {
		ch_mb.destroy()
	}
	mut mb_vals := [1, 2, 3, 4]
	defer {
		unsafe { mb_vals.free() }
	}
	for v in mb_vals {
		_ = ch_mb.send(mut bg, v)!
	}
	ch_mb.close()
	mut b_mb := new_batch[int](BatchConfig{
		capacity: 2
	})!
	defer {
		b_mb.destroy()
	}
	mut sc_mb := [1, 1]
	defer {
		unsafe { sc_mb.free() }
	}
	mut vs_mb := VecSink{
		items:  []int{cap: 4}
		script: sc_mb
	}
	defer {
		unsafe { vs_mb.items.free() }
	}
	sink_mb := new_batch_sink_ref[int](vec_sink_write, voidptr(&vs_mb))!
	drep_mb := drain_channel_to_sink[int](mut bg, mut ch_mb, mut b_mb, sink_mb, DrainConfig{
		max_batches: resources.finite_limit(1)
	})!
	assert drep_mb.batches_flushed == 1 && drep_mb.items_written == 2 && vs_mb.items.len == 2

	// 6. Sink returning len + 1 -> err_zero_progress
	mut sc_over := [3]
	defer {
		unsafe { sc_over.free() }
	}
	mut vs_over := VecSink{
		items:  []int{cap: 4}
		script: sc_over
	}
	defer {
		unsafe { vs_over.items.free() }
	}
	b5.push(10)!
	b5.push(20)!
	sink_over := new_batch_sink_ref[int](vec_sink_write, voidptr(&vs_over))!
	if _, _ := flush_batch_to_sink(mut bg, mut b5, sink_over) {
		assert false
	} else {
		assert errors.code_of(err) == err_zero_progress
		errors.destroy_error(err)
	}
}

fn test_batch_copy_try_push_and_slice_overflow() ! {
	mut b5 := &Batch[int]{}
	unsafe {
		*b5 = new_batch[int](BatchConfig{
			capacity: 4
		})!
	}
	assert b5.try_push(10)!
	assert b5.try_push(20)!
	assert b5.try_push(30)!
	b5.set(0, 99)!
	assert b5.at(0)! == 99
	mut b_dst := &Batch[int]{}
	unsafe {
		*b_dst = new_batch[int](BatchConfig{
			capacity: 3
		})!
	}
	copied := b5.copy_into(mut b_dst)!
	assert copied == 3 && b_dst.len() == 3 && b_dst.at(0)! == 99
	pushed := b_dst.try_push(40)!
	assert !pushed
	b_dst.clear()
	assert b_dst.is_empty()
	b_dst.destroy()
	b5.destroy()
	unsafe {
		free(b_dst)
		free(b5)
	}

	mut arr5 := [1, 2, 3, 4, 5]
	if _ := new_slice_source[int](arr5, max_u64 - 2) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	unsafe { arr5.free() }
}

struct HardeningProdArgs {
mut:
	ch         Channel[int]
	ctx        bctx.Context
	start_id   int
	count      int
	accepted   int
	canceled   int
	closed_cnt int
	other_err  int
	use_to     bool
}

fn hardening_prod_worker(mut a HardeningProdArgs) {
	for i := 0; i < a.count; i++ {
		if a.use_to {
			mut tctx, mut tcancel := bctx.with_timeout(mut a.ctx, 2 * time.millisecond, bctx.ContextOptions{
				max_callbacks: 4
				max_children:  4
			}) or {
				errors.destroy_error(err)
				a.other_err++
				return
			}
			if _ := a.ch.send(mut tctx, a.start_id + i) {
				a.accepted++
			} else {
				code := errors.code_of(err)
				errors.destroy_error(err)
				if code == err_canceled || code == err_deadline_exceeded {
					a.canceled++
				} else if code == err_closed {
					a.closed_cnt++
					tcancel.close()
					tctx.destroy()
					return
				} else {
					a.other_err++
				}
			}
			tcancel.close()
			tctx.destroy()
		} else {
			if _ := a.ch.send(mut a.ctx, a.start_id + i) {
				a.accepted++
			} else {
				code := errors.code_of(err)
				errors.destroy_error(err)
				if code == err_canceled || code == err_deadline_exceeded {
					a.canceled++
				} else if code == err_closed {
					a.closed_cnt++
					return
				} else {
					a.other_err++
				}
			}
		}
	}
}

struct HardeningConsArgs {
mut:
	ch       Channel[int]
	ctx      bctx.Context
	received int
	canceled int
	eos      bool
	other    int
}

fn hardening_cons_worker(mut a HardeningConsArgs) {
	for {
		if _, ok := a.ch.recv(mut a.ctx) {
			if !ok {
				a.eos = true
				return
			}
			a.received++
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			if code == err_canceled || code == err_deadline_exceeded {
				a.canceled++
				return
			}
			a.other++
			return
		}
	}
}

fn hardening_try_send_isolated(mut ch Channel[int], v int) int {
	ok := ch.try_send(v) or {
		errors.destroy_error(err)
		return 0
	}
	return if ok { 1 } else { 0 }
}

struct HeapDropConcurrentArgs {
mut:
	ch         Channel[HeapItem]
	start_id   int
	count      int
	freed_here int
	received   int
}

fn heap_drop_concurrent_producer(mut a HeapDropConcurrentArgs) {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	for i := 0; i < a.count; i++ {
		item := new_heap_item(a.start_id + i)
		if res := a.ch.send(mut bg, item) {
			if res.status == .dropped_oldest && res.has_evicted {
				destroy_heap_item(res.evicted, voidptr(&a.freed_here))
			}
		} else {
			errors.destroy_error(err)
			destroy_heap_item(item, voidptr(&a.freed_here))
			return
		}
	}
}

fn heap_drop_concurrent_consumer(mut a HeapDropConcurrentArgs) {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	for {
		item, ok := a.ch.recv(mut bg) or {
			errors.destroy_error(err)
			return
		}
		if !ok {
			return
		}
		a.received++
		destroy_heap_item(item, voidptr(&a.freed_here))
	}
}

fn test_channel_concurrent_close_cancel_timeout_and_drop_oldest_tsan() ! {
	// 1. Concurrent close + cancel + short timeout + try_send storm under TSan & LSan
	for _ in 0 .. 4 {
		mut bg := bctx.background()
		mut cctx, mut cancel := bctx.with_cancel_bounded(mut bg, 16, 16)!
		mut ch := new_channel[int](ChannelConfig{
			capacity:     2
			backpressure: .block
		})!

		mut p1 := &HardeningProdArgs{
			ch:       ch.clone_handle()!
			ctx:      cctx
			start_id: 1
			count:    150
			use_to:   false
		}
		mut p2 := &HardeningProdArgs{
			ch:       ch.clone_handle()!
			ctx:      bg
			start_id: 1001
			count:    150
			use_to:   true
		}
		mut p3 := &HardeningProdArgs{
			ch:       ch.clone_handle()!
			ctx:      bg
			start_id: 2001
			count:    150
			use_to:   false
		}
		mut c1 := &HardeningConsArgs{
			ch:  ch.clone_handle()!
			ctx: cctx
		}
		mut c2 := &HardeningConsArgs{
			ch:  ch.clone_handle()!
			ctx: bg
		}

		tp1 := spawn hardening_prod_worker(mut p1)
		tp2 := spawn hardening_prod_worker(mut p2)
		tp3 := spawn hardening_prod_worker(mut p3)
		tc1 := spawn hardening_cons_worker(mut c1)
		tc2 := spawn hardening_cons_worker(mut c2)

		mut main_try_sent := 0
		for s := 0; s < 16; s++ {
			_ = ch.stats()
			main_try_sent += hardening_try_send_isolated(mut ch, 9000 + s)
			if s == 6 {
				cancel.cancel()
			}
			if s == 12 {
				ch.close()
			}
			time.sleep(200 * time.microsecond)
		}
		ch.close()
		tp1.wait()
		tp2.wait()
		tp3.wait()
		tc1.wait()
		tc2.wait()

		assert p1.other_err == 0 && p2.other_err == 0 && p3.other_err == 0
		assert c1.other == 0 && c2.other == 0
		st := ch.stats()
		assert u64(p1.accepted + p2.accepted + p3.accepted + main_try_sent) == st.enqueued
		assert u64(c1.received + c2.received) == st.dequeued
		assert st.offered == st.enqueued + st.dropped_newest + st.rejected_full +
			st.canceled_sends + st.closed_sends
		assert st.enqueued == st.dequeued + st.dropped_oldest + u64(st.current_len)
		assert st.current_len == 0

		p1.ch.destroy()
		p2.ch.destroy()
		p3.ch.destroy()
		c1.ch.destroy()
		c2.ch.destroy()
		ch.destroy()
		cancel.close()
		cctx.destroy()
		bg.destroy()
		unsafe {
			free(p1)
			free(p2)
			free(p3)
			free(c1)
			free(c2)
		}
	}

	// 2. Concurrent .drop_oldest HeapItem ownership conservation (every item freed exactly once)
	mut hch := new_channel[HeapItem](ChannelConfig{
		capacity:     4
		backpressure: .drop_oldest
	})!
	defer {
		hch.destroy()
	}
	mut hp1 := &HeapDropConcurrentArgs{
		ch:       hch.clone_handle()!
		start_id: 1
		count:    250
	}
	mut hp2 := &HeapDropConcurrentArgs{
		ch:       hch.clone_handle()!
		start_id: 1001
		count:    250
	}
	mut hc1 := &HeapDropConcurrentArgs{
		ch: hch.clone_handle()!
	}
	mut hc2 := &HeapDropConcurrentArgs{
		ch: hch.clone_handle()!
	}
	htp1 := spawn heap_drop_concurrent_producer(mut hp1)
	htp2 := spawn heap_drop_concurrent_producer(mut hp2)
	htc1 := spawn heap_drop_concurrent_consumer(mut hc1)
	htc2 := spawn heap_drop_concurrent_consumer(mut hc2)
	htp1.wait()
	htp2.wait()
	hch.close()
	htc1.wait()
	htc2.wait()

	assert hp1.freed_here + hp2.freed_here + hc1.freed_here + hc2.freed_here == 500
	hst := hch.stats()
	assert hst.offered == 500 && hst.enqueued == 500
	assert hst.dequeued + hst.dropped_oldest == 500 && hst.current_len == 0

	hp1.ch.destroy()
	hp2.ch.destroy()
	hc1.ch.destroy()
	hc2.ch.destroy()
	unsafe {
		free(hp1)
		free(hp2)
		free(hc1)
		free(hc2)
	}
}

fn assert_zero_seq_snapshot_rejected(cfg CheckpointStoreConfig, payload []u8) ! {
	mut st0 := open_checkpoint_store_memory(cfg)!
	defer {
		st0.destroy()
	}
	mut zsnap := st0.j.snapshot(payload)!
	zsnap.destroy()
	raw_len := int(st0.size_bytes())
	mut raw := []u8{len: raw_len, cap: raw_len}
	defer {
		unsafe { raw.free() }
	}
	_ = st0.copy_raw_bytes_into(mut raw)!
	if mut z_re := open_checkpoint_store_memory_from_bytes(raw, cfg) {
		z_re.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_corrupt_checkpoint
	}
}

fn test_checkpoint_hardening_u32_framing_and_zero_seq_snapshot() ! {
	// 1. Exact accept/reject boundary for u32 FCKP + 2x journal record framing limit (snapshot marker headroom)
	max_ok_state := u64(max_u32) - u64(72) - u64(checkpoint_header_bytes + 1)
	ok_min := min_checkpoint_store_bytes(1, max_ok_state)!
	assert ok_min > max_ok_state
	if _ := min_checkpoint_store_bytes(1, max_ok_state + 1) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}
	if mut bad_u32 := open_checkpoint_store_memory(CheckpointStoreConfig{
		pipeline_id:     'p'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: max_ok_state + 1
		max_total_bytes: u64(max_u32) * 4
	})
	{
		bad_u32.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}

	// 2. Otherwise-empty journal containing a snapshot at seq == 0 MUST fail closed with err_corrupt_checkpoint
	//    both for malformed payload [0] AND for a structurally valid FCKP payload (pinning snap_seq == 0 guard).
	cfg := CheckpointStoreConfig{
		pipeline_id:     'zsnap'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .strict_fail
		max_state_bytes: 32
		max_total_bytes: 4096
	}
	bad_zero_payload := [u8(0)]
	valid_fckp_state := [u8(7)]
	valid_fckp_at_zero := encode_fckp('zsnap', .at_least_once, 1, 10, 0, false, valid_fckp_state)
	defer {
		unsafe {
			bad_zero_payload.free()
			valid_fckp_state.free()
			valid_fckp_at_zero.free()
		}
	}
	assert_zero_seq_snapshot_rejected(cfg, bad_zero_payload)!
	assert_zero_seq_snapshot_rejected(cfg, valid_fckp_at_zero)!
}
