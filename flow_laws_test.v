module flow

import base.context as bctx
import base.errors
import base.resources

struct LcgRng {
mut:
	state u64
}

fn (mut r LcgRng) next_u32() u32 {
	r.state = r.state * u64(6364136223846793005) + u64(1442695040888963407)
	return u32(r.state >> 32)
}

fn (mut r LcgRng) next_int(bound int) int {
	return int(r.next_u32() % u32(bound))
}

// Independent plain-array FIFO ring oracle.
struct OracleRing {
mut:
	buf []i64
	cap int
}

fn (mut o OracleRing) push_fail_fast(v i64) bool {
	if o.buf.len >= o.cap {
		return false
	}
	o.buf << v
	return true
}

fn (mut o OracleRing) push_drop_oldest(v i64) (bool, i64) {
	if o.buf.len >= o.cap {
		ev := o.buf[0]
		for i in 1 .. o.buf.len {
			o.buf[i - 1] = o.buf[i]
		}
		o.buf[o.buf.len - 1] = v
		return true, ev
	}
	o.buf << v
	return false, 0
}

fn (mut o OracleRing) pop() (i64, bool) {
	if o.buf.len == 0 {
		return 0, false
	}
	v := o.buf[0]
	for i in 1 .. o.buf.len {
		o.buf[i - 1] = o.buf[i]
	}
	o.buf.trim(o.buf.len - 1)
	return v, true
}

fn assert_channel_conservation(ch &Channel[i64]) {
	st := ch.stats()
	assert st.current_len >= 0 && st.current_len <= st.capacity
	assert st.current_len <= st.high_water && st.high_water <= st.capacity
	assert st.offered == st.enqueued + st.dropped_newest + st.rejected_full + st.canceled_sends + st.closed_sends
	assert st.enqueued == st.dequeued + st.dropped_oldest + u64(st.current_len)
}

struct LawChannelBox {
mut:
	bg     bctx.Context
	ch     Channel[i64]
	oracle OracleRing
}

fn test_law_channel_boundedness_and_conservation() ! {
	mut caps := [1, 2, 5, 16]
	defer {
		unsafe { caps.free() }
	}
	mut policies := [BackpressurePolicy.fail_fast, .drop_newest, .drop_oldest]
	defer {
		unsafe { policies.free() }
	}
	mut rng := LcgRng{
		state: u64(0x5eed1234cafe0001)
	}

	for c in caps {
		for pol in policies {
			mut box := &LawChannelBox{
				bg:     bctx.background()
				ch:     new_channel[i64](ChannelConfig{
					capacity:     c
					backpressure: pol
				})!
				oracle: OracleRing{
					buf: []i64{cap: c}
					cap: c
				}
			}
			mut oracle_hw := 0
			for step in 0 .. 120 {
				op := rng.next_int(4)
				val := i64(step + 1)
				if op == 0 || op == 1 {
					// send
					if res := box.ch.send(mut box.bg, val) {
						match pol {
							.fail_fast {
								assert res.status == .accepted
								assert box.oracle.push_fail_fast(val)
							}
							.drop_newest {
								if box.oracle.buf.len < box.oracle.cap {
									assert res.status == .accepted
									assert box.oracle.push_fail_fast(val)
								} else {
									assert res.status == .dropped_newest
								}
							}
							.drop_oldest {
								had_ev, ev := box.oracle.push_drop_oldest(val)
								if had_ev {
									assert res.status == .dropped_oldest && res.has_evicted
										&& res.evicted == ev
								} else {
									assert res.status == .accepted && !res.has_evicted
								}
							}
							else {}
						}
					} else {
						assert pol == .fail_fast && errors.code_of(err) == err_full
						errors.destroy_error(err)
						assert !box.oracle.push_fail_fast(val)
					}
				} else if op == 2 {
					// try_send
					enq := box.ch.try_send(val)!
					assert enq == box.oracle.push_fail_fast(val)
				} else {
					// try_recv
					tr := box.ch.try_recv()!
					ov, ook := box.oracle.pop()
					if ook {
						assert tr.status == .item && tr.value == ov
					} else {
						assert tr.status == .empty
					}
				}
				if box.oracle.buf.len > oracle_hw {
					oracle_hw = box.oracle.buf.len
				}
				assert box.ch.stats().high_water == oracle_hw
				assert_channel_conservation(&box.ch)
			}
			box.ch.close()
			for {
				v, ok := box.ch.recv(mut box.bg)!
				ov, ook := box.oracle.pop()
				assert ok == ook
				if !ok {
					break
				}
				assert v == ov
			}
			assert_channel_conservation(&box.ch)
			unsafe { box.oracle.buf.free() }
			box.ch.destroy()
			box.bg.destroy()
			unsafe { free(box) }
		}
	}
}

struct LawSink {
mut:
	items    []i64
	max_step int
	rng      LcgRng
}

fn law_sink_write(mut _ bctx.Context, batch &Batch[i64], user_data voidptr) !int {
	mut s := unsafe { &LawSink(user_data) }
	n := batch.len()
	mut w := 1 + s.rng.next_int(n)
	if w > s.max_step {
		w = s.max_step
	}
	if w > n {
		w = n
	}
	for i in 0 .. w {
		v := batch.at(i)!
		if s.items.len < s.items.cap {
			s.items << v
		}
	}
	return w
}

fn law_stage_fn(mut _ bctx.Context, v i64, _ voidptr) !(i64, bool) {
	if v % 3 == 0 {
		return 0, false
	}
	return v * 10 + 1, true
}

fn test_law_fused_pipeline_conservation_and_order() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut src_items := []i64{len: 50, cap: 50}
	mut expected := []i64{cap: 50}
	defer {
		unsafe {
			src_items.free()
			expected.free()
		}
	}
	for i in 0 .. 50 {
		v := i64(i + 1)
		src_items[i] = v
		if v % 3 != 0 {
			expected << v * 10 + 1
		}
	}

	mut ssrc := new_slice_source[i64](src_items, 0)!
	stg := new_stage_ref[i64](law_stage_fn, unsafe { nil })!
	mut b := new_batch[i64](BatchConfig{
		capacity: 7
	})!
	defer {
		b.destroy()
	}
	mut lsink := LawSink{
		items:    []i64{cap: 50}
		max_step: 4
		rng:      LcgRng{
			state: u64(0xdeadbeef12345678)
		}
	}
	defer {
		unsafe { lsink.items.free() }
	}
	sink := new_batch_sink_ref[i64](law_sink_write, voidptr(&lsink))!
	mut stgs := [stg]
	defer {
		unsafe { stgs.free() }
	}
	rep := run_batch_pipeline[i64](mut bg, ssrc.as_source_ref(), stgs, mut b, sink, PipelineConfig[i64]{
		max_items: resources.unlimited_limit()
	})!
	assert rep.reached_eof
	assert rep.items_read == rep.items_filtered + rep.items_emitted
	assert rep.items_emitted == rep.items_written
	assert lsink.items.len == expected.len
	for i in 0 .. expected.len {
		assert lsink.items[i] == expected[i]
	}
}

fn test_law_checkpoint_headroom_recovery_and_idempotent_replay() ! {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	cfg := CheckpointStoreConfig{
		pipeline_id:     'law-pipe'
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
	// Stream of [1..10], checkpoint after [1..4]
	mut sum_full := i64(0)
	for i in 1 .. 11 {
		sum_full += i64(i)
	}
	s2 := [u8(2)]
	defer {
		unsafe { s2.free() }
	}
	s4 := [u8(4)]
	defer {
		unsafe { s4.free() }
	}
	_ = st.save(&bg, 1, 2, 100, true, s2)!
	_ = st.save(&bg, 2, 4, 200, true, s4)!
	_ = st.compact()!

	raw_len := int(st.size_bytes())
	mut raw := []u8{len: raw_len, cap: raw_len}
	defer {
		unsafe { raw.free() }
	}
	_ = st.copy_raw_bytes_into(mut raw)!

	// Reopen and replay from latest() + remaining suffix via SliceSource + run_checkpointed_batch
	mut full_ids := [i64(1), 2, 3, 4, 5, 6, 7, 8, 9, 10]
	defer {
		unsafe { full_ids.free() }
	}
	for _ in 0 .. 2 {
		mut st2 := open_checkpoint_store_memory_from_bytes(raw, cfg)!
		defer {
			st2.destroy()
		}
		mut ck, ok := st2.latest()!
		defer {
			ck.destroy()
		}
		assert ok && ck.epoch() == 2 && ck.source_offset() == 4
		mut replayed := i64(0)
		mut emitted := []i64{cap: 10}
		defer {
			unsafe { emitted.free() }
		}
		for i in 1 .. int(ck.source_offset()) + 1 {
			replayed += i64(i)
			emitted << i64(i)
		}
		mut ssrc := new_slice_source[i64](full_ids[int(ck.source_offset())..], ck.source_offset())!
		src_ref := ssrc.as_source_ref()
		mut rb := new_batch[i64](BatchConfig{
			capacity: 6
		})!
		defer {
			rb.destroy()
		}
		for {
			item, has_more := src_ref.next(mut bg)!
			if !has_more {
				break
			}
			rb.push(item)!
		}
		mut lsink := LawSink{
			items:    []i64{cap: 10}
			max_step: 6
			rng:      LcgRng{
				state: u64(0x11223344)
			}
		}
		defer {
			unsafe { lsink.items.free() }
		}
		sink_ref := new_batch_sink_ref[i64](law_sink_write, voidptr(&lsink))!
		s_end := [u8(10)]
		defer {
			unsafe { s_end.free() }
		}
		_ = run_checkpointed_batch[i64](mut bg, mut rb, sink_ref, mut st2, ck.epoch() + 1,
			ssrc.offset(), 300, true, s_end)!
		for v in lsink.items {
			replayed += v
			emitted << v
		}
		assert replayed == sum_full
		assert emitted.len == full_ids.len
		for idx in 0 .. full_ids.len {
			assert emitted[idx] == full_ids[idx]
		}
		mut ck_final, ok_final := st2.latest()!
		assert ok_final && ck_final.epoch() == 3 && ck_final.source_offset() == 10
		ck_final.destroy()
	}

	// Append epoch 3, then simulate torn tail at +5 bytes
	s6 := [u8(6)]
	defer {
		unsafe { s6.free() }
	}
	_ = st.save(&bg, 3, 6, 300, true, s6)!
	raw3_len := int(st.size_bytes())
	mut raw3 := []u8{len: raw3_len, cap: raw3_len}
	defer {
		unsafe { raw3.free() }
	}
	_ = st.copy_raw_bytes_into(mut raw3)!
	cut := raw_len + 5
	if mut bad := open_checkpoint_store_memory_from_bytes(raw3[..cut], cfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_checkpoint
		errors.destroy_error(err)
	}
	trunc_cfg := CheckpointStoreConfig{
		pipeline_id:     'law-pipe'
		delivery:        .at_least_once
		durability:      .memory_only
		recovery:        .truncate_corrupt_tail
		max_state_bytes: 32
		max_total_bytes: 4096
	}
	mut rec_st := open_checkpoint_store_memory_from_bytes(raw3[..cut], trunc_cfg)!
	defer {
		rec_st.destroy()
	}
	mut ck_rec, ok_rec := rec_st.latest()!
	defer {
		ck_rec.destroy()
	}
	assert ok_rec && ck_rec.epoch() == 2 && rec_st.recovery_report().had_corrupt_tail
}

struct LawMpmcArgs {
mut:
	ch    Channel[i64]
	start i64
	count int
	sum   i64
	seen  []bool
}

fn law_mpmc_prod(mut a LawMpmcArgs) {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	for i in 0 .. a.count {
		_ = a.ch.send(mut bg, a.start + i64(i)) or {
			errors.destroy_error(err)
			return
		}
	}
}

fn law_mpmc_cons(mut a LawMpmcArgs) {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut s := i64(0)
	for {
		v, ok := a.ch.recv(mut bg) or {
			errors.destroy_error(err)
			break
		}
		if !ok {
			break
		}
		s += v
		if v >= 1 && v < a.seen.len {
			a.seen[int(v)] = true
		}
	}
	a.sum = s
}

fn test_law_concurrent_mpmc_conservation() ! {
	mut ch := new_channel[i64](ChannelConfig{
		capacity:     4
		backpressure: .block
	})!
	defer {
		ch.destroy()
	}
	mut p1 := &LawMpmcArgs{
		ch:    ch.clone_handle()!
		start: 1
		count: 150
	}
	mut p2 := &LawMpmcArgs{
		ch:    ch.clone_handle()!
		start: 151
		count: 150
	}
	mut c1 := &LawMpmcArgs{
		ch:   ch.clone_handle()!
		seen: []bool{len: 301, cap: 301}
	}
	mut c2 := &LawMpmcArgs{
		ch:   ch.clone_handle()!
		seen: []bool{len: 301, cap: 301}
	}
	defer {
		p1.ch.destroy()
		p2.ch.destroy()
		c1.ch.destroy()
		c2.ch.destroy()
		unsafe {
			c1.seen.free()
			c2.seen.free()
			free(p1)
			free(p2)
			free(c1)
			free(c2)
		}
	}
	tp1 := spawn law_mpmc_prod(mut p1)
	tp2 := spawn law_mpmc_prod(mut p2)
	tc1 := spawn law_mpmc_cons(mut c1)
	tc2 := spawn law_mpmc_cons(mut c2)
	tp1.wait()
	tp2.wait()
	ch.close()
	tc1.wait()
	tc2.wait()
	assert c1.sum + c2.sum == i64(300) * i64(301) / 2
	for id in 1 .. 301 {
		assert c1.seen[id] != c2.seen[id]
	}
	assert_channel_conservation(&ch)
}
