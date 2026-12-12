module telemetry

import base.clock
import base.context as bctx
import base.errors
import flow.window
import kernels.units
import math
import os
import storage.journal
import storage.pages
import tasks.byteio
import time

fn make_ts(sec i64) clock.Timestamp {
	return clock.new_timestamp(sec, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		panic('bad ts')
	}
}

fn make_sample(sid u64, cid u32, seq u64, sec i64, val f64, u units.Unit, q SampleQuality) Sample {
	q_val := units.new_quantity(val, u) or {
		errors.destroy_error(err)
		panic('bad quantity')
	}
	return new_sample(sid, cid, seq, make_ts(sec), q_val, q) or {
		errors.destroy_error(err)
		panic('bad sample')
	}
}

fn test_sample_validate_convert_and_errors() {
	// Zero value & invalid samples -> 50204
	if _ := Sample{}.validate() {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_sample
	}
	bad_q := units.new_quantity(10.0, units.unit_celsius())!
	s_unset_q := Sample{
		sensor_id: 1
		ts:        make_ts(100)
		quantity:  bad_q
		quality:   .unset
	}
	if _ := s_unset_q.validate() {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_sample
	}

	// Overflow timestamp -> 50213
	ts_over := clock.new_timestamp(i64(9223372037), 0, 0, .utc_z, 0, .manual)!
	s_over := Sample{
		sensor_id: 1
		ts:        ts_over
		quantity:  bad_q
		quality:   .good
	}
	if _ := s_over.timestamp_ns() {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_overflow
	}
	if _ := s_over.validate() {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_overflow
	}

	// Valid Celsius -> Kelvin & Fahrenheit
	s := make_sample(42, 3, 7, 1000, 25.0, units.unit_celsius(), .good)
	s.validate()!
	assert s.timestamp_ns()! == 1000 * i64(time.second)
	sk := s.convert(units.unit_kelvin())!
	assert math.abs(sk.quantity.value() - 298.15) < 1e-9
	sf := sk.convert(units.unit_fahrenheit())!
	assert math.abs(sf.quantity.value() - 77.0) < 1e-9

	// Incompatible dimension -> 50205; invalid target unit -> 50215
	if _ := s.convert(units.unit_meter()) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_dimension_mismatch
	}
	if _ := s.convert(units.Unit{}) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_input
	}
}

fn test_sample_batch_soa_quality_and_atomicity() {
	// Uninitialized -> 50202
	mut zb := SampleBatch{}
	if _ := zb.push(make_sample(1, 0, 1, 10, 1.0, units.unit_celsius(), .good)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_uninitialized
	}
	if _ := zb.at(0) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_uninitialized
	}
	if _ := zb.values_view() {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_uninitialized
	}

	// Bad config -> 50201
	if mut b0 := new_sample_batch(SampleBatchConfig{
		capacity:       0
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})
	{
		b0.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}
	if mut b1 := new_sample_batch(SampleBatchConfig{
		capacity:       4
		canonical_unit: units.unit_celsius()
		quality_policy: .unset
	})
	{
		b1.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}

	mut b := new_sample_batch(SampleBatchConfig{
		capacity:       2
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		zero_on_clear:  true
	})!
	defer {
		b.destroy()
	}
	assert b.is_empty()
	assert !b.is_full()
	assert b.cap() == 2

	// Wrong dimension -> 50205, atomic
	if _ := b.push(make_sample(1, 0, 1, 10, 5.0, units.unit_meter(), .good)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_dimension_mismatch
	}
	assert b.len() == 0

	// Quality filtering
	st_bad := b.push(make_sample(1, 0, 1, 10, 99.0, units.unit_celsius(), .bad))!
	assert st_bad == .filtered_quality
	st_unc := b.push(make_sample(1, 0, 2, 11, 99.0, units.unit_celsius(), .uncertain))!
	assert st_unc == .filtered_quality
	assert b.filtered_quality_count() == 2
	assert b.len() == 0

	// Accept 2 samples (Celsius + Kelvin)
	assert b.push(make_sample(1, 2, 10, 20, 20.0, units.unit_celsius(), .good))! == .accepted
	assert b.push(make_sample(2, 3, 11, 21, 303.15, units.unit_kelvin(), .good))! == .accepted
	assert b.is_full()

	// Full -> 50206 atomic
	if _ := b.push(make_sample(3, 0, 12, 22, 10.0, units.unit_celsius(), .good)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_full
	}
	assert b.len() == 2

	// SoA views & at()
	vv := b.values_view()!
	tv := b.timestamps_ns_view()!
	sv := b.sensor_ids_view()!
	qv := b.qualities_view()!
	assert vv.len() == 2 && math.abs(vv.at(0)! - 20.0) < 1e-9 && math.abs(vv.at(1)! - 30.0) < 1e-9
	assert tv.at(0)! == 20 * i64(time.second) && tv.at(1)! == 21 * i64(time.second)
	assert sv.at(0)! == 1 && sv.at(1)! == 2
	assert qv.at(0)! == .good && qv.at(1)! == .good
	s1 := b.at(1)!
	assert s1.sensor_id == 2 && s1.channel_id == 3 && s1.seq == 11
	assert math.abs(s1.quantity.value() - 30.0) < 1e-9

	// Out of bounds at() -> 50215
	if _ := b.at(2) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_input
	}

	b.clear()
	assert b.is_empty()
}

fn failing_sensor_read(mut _ bctx.Context, _ voidptr) !(Sample, bool) {
	return error('sensor io error')
}

fn test_sensor_ref_and_slice_sensor() {
	// Nil read_fn -> 50215
	if _ := new_sensor_ref(unsafe { nil }, unsafe { nil }) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_input
	}
	// Uninitialized SensorRef -> 50202
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	if _, _ := (SensorRef{}).read(mut bg) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_uninitialized
	}

	// Failing sensor -> 50212
	s_fail := new_sensor_ref(failing_sensor_read, unsafe { nil })!
	if _, _ := s_fail.read(mut bg) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_io_failed
	}

	// Preflight !dst.is_full() before read so full batch never drops sample
	mut arr := [
		make_sample(1, 0, 1, 10, 10.0, units.unit_celsius(), .good),
		make_sample(1, 0, 2, 11, 20.0, units.unit_celsius(), .good),
	]
	defer {
		unsafe { arr.free() }
	}
	mut ss := new_slice_sensor(arr)
	sref := ss.as_sensor_ref()
	mut b := new_sample_batch(SampleBatchConfig{
		capacity:       1
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		b.destroy()
	}
	rep1 := sref.read_into_batch(mut bg, mut b, 5)!
	assert rep1.read_count == 1 && rep1.accepted_count == 1 && !rep1.reached_eof
	assert ss.remaining() == 1

	// Next read into capacity=2 batch gets remaining sample + EOF
	mut b2 := new_sample_batch(SampleBatchConfig{
		capacity:       2
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		b2.destroy()
	}
	rep2 := sref.read_into_batch(mut bg, mut b2, 3)!
	assert rep2.read_count == 1 && rep2.accepted_count == 1 && rep2.reached_eof
	assert ss.remaining() == 0

	// Canceled & deadline exceeded contexts -> 50208 / 50209
	mut cctx, mut cancel := bctx.with_cancel_bounded(mut bg, 8, 8)!
	defer {
		cancel.close()
		cctx.destroy()
	}
	cancel.cancel()
	if _, _ := sref.read(mut cctx) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_canceled
	}
	mut empty_ctx := bctx.Context{}
	if _, _ := sref.read(mut empty_ctx) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_context
	}
}

struct MemSpoolWriter {
mut:
	buf []u8
}

fn mem_spool_write(user_data voidptr, data []u8) !int {
	mut w := unsafe { &MemSpoolWriter(user_data) }
	for b in data {
		if w.buf.len < w.buf.cap {
			w.buf << b
		}
	}
	return data.len
}

fn spool_write_code_collision(_ voidptr, _ []u8) !int {
	return errors.new_literal(40108, .invalid_input, 'writer buffer too small')
}

fn spool_write_then_cancel(user_data voidptr, _ []u8) !int {
	mut cancel := unsafe { &bctx.Cancel(user_data) }
	cancel.cancel()
	// Report a partial write so the next journal iteration checks the context.
	return 1
}

fn test_spool_export_preserves_writer_error_and_maps_journal_cancellation() {
	mut sp := open_spool_memory(SpoolConfig{
		max_samples:     2
		max_total_bytes: min_spool_bytes(2)!
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .memory_only
		recovery:        .strict_fail
	})!
	defer {
		sp.destroy()
	}
	_ = sp.append(make_sample(1, 0, 1, 10, 25.0, units.unit_celsius(), .good))!
	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	bad_writer := byteio.new_writer_ref(spool_write_code_collision, unsafe { nil })!
	if _ := sp.export_to(&ctx, bad_writer) {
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

	mut cctx, mut cancel := bctx.with_cancel_bounded(mut ctx, 8, 8)!
	defer {
		cancel.close()
		cctx.destroy()
	}
	cancel_writer := byteio.new_writer_ref(spool_write_then_cancel, voidptr(&cancel))!
	if _ := sp.export_to(&cctx, cancel_writer) {
		assert false
	} else {
		code := err.code()
		category := errors.category_of(err)
		errors.destroy_error(err)
		assert code == err_canceled
		assert category == .canceled
	}
}

fn test_spool_headroom_loss_policies_ack_compact_reopen_and_corrupt() {
	min2 := min_spool_bytes(2)!
	assert min2 == 408 + 2 * 116

	// 1-byte-short max_total_bytes -> 50201
	if mut z0 := open_spool_memory(SpoolConfig{
		max_samples:     2
		max_total_bytes: min2 - 1
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	})
	{
		z0.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}

	// Empty file path -> 50201
	if mut z1 := open_spool_file('', SpoolConfig{
		max_samples:     2
		max_total_bytes: min2
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .memory_only
		recovery:        .strict_fail
	})
	{
		z1.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}

	// .drop_oldest with 3 successive evictions (5 samples in cap=2)
	cfg_old := SpoolConfig{
		max_samples:     2
		max_total_bytes: min2
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut sp := open_spool_memory(cfg_old)!
	defer {
		sp.destroy()
	}
	for i := 1; i <= 5; i++ {
		m := sp.append(make_sample(1, 0, u64(i), i64(i * 10), f64(20 + i), units.unit_celsius(),
			.good))!
		if i <= 2 {
			assert m.status == .appended
		} else {
			assert m.status == .dropped_oldest
		}
	}
	st := sp.stats()
	assert st.offered == 5 && st.appended == 5 && st.retained == 2
	assert st.dropped_oldest == 3 && st.acked_seq == 0

	// Export raw bytes and reopen
	mut raw := []u8{len: int(sp.size_bytes()), cap: int(sp.size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	copied := sp.copy_raw_bytes_into(mut raw)!
	assert copied == raw.len

	// Unit mismatch on reopen (Celsius vs Kelvin) -> 50205
	if mut z2 := open_spool_memory_from_bytes(raw, SpoolConfig{
		max_samples:     2
		max_total_bytes: min2
		canonical_unit:  units.unit_kelvin()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	})
	{
		z2.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_dimension_mismatch
	}

	mut sp2 := open_spool_memory_from_bytes(raw, cfg_old)!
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
	s_a, ok_a := cur.next(&bg, mut sp2)!
	s_b, ok_b := cur.next(&bg, mut sp2)!
	_, ok_c := cur.next(&bg, mut sp2)!
	assert ok_a && ok_b && !ok_c
	assert s_a.sample.seq == 4 && s_b.sample.seq == 5

	// Ack all + compact + reopen -> clean EOF, unit check still enforced, next append at L+1
	sp2.ack_up_to(s_b.journal_seq)!
	_ = sp2.compact_acked()!
	// Cursor invalidated by compaction -> 50216
	if _, _ := cur.next(&bg, mut sp2) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_cursor_invalidated
	}

	mut raw_empty := []u8{len: int(sp2.size_bytes()), cap: int(sp2.size_bytes())}
	defer {
		unsafe { raw_empty.free() }
	}
	_ = sp2.copy_raw_bytes_into(mut raw_empty)!

	// Empty compacted spool still enforces unit mismatch -> 50205!
	if mut z3 := open_spool_memory_from_bytes(raw_empty, SpoolConfig{
		max_samples:     2
		max_total_bytes: min2
		canonical_unit:  units.unit_kelvin()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	})
	{
		z3.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_dimension_mismatch
	}

	mut sp3 := open_spool_memory_from_bytes(raw_empty, cfg_old)!
	defer {
		sp3.destroy()
	}
	mut cur3 := sp3.replay_unacked()!
	defer {
		cur3.destroy()
	}
	_, has_any := cur3.next(&bg, mut sp3)!
	assert !has_any
	m_next := sp3.append(make_sample(1, 0, 6, 60, 26.0, units.unit_celsius(), .good))!
	assert m_next.journal_seq == s_b.journal_seq + 1

	// byteio export_to
	mut mw := MemSpoolWriter{
		buf: []u8{cap: int(sp3.size_bytes())}
	}
	defer {
		unsafe { mw.buf.free() }
	}
	wref := byteio.new_writer_ref(mem_spool_write, voidptr(&mw))!
	exp_bytes := sp3.export_to(&bg, wref)!
	assert exp_bytes == sp3.size_bytes() && mw.buf.len == int(exp_bytes)

	// CRC-valid malformed TSMP (ts_source = 0) -> 50211 on reopen
	mut j_bad := journal.open_memory(journal.JournalConfig{
		durability:       .memory_only
		checksum:         .crc32c
		recovery:         .strict_fail
		max_record_bytes: 80
		max_total_bytes:  min2
	})!
	defer {
		j_bad.destroy()
	}
	mut bad_tsmp := encode_tsmp(make_sample(1, 0, 1, 10, 25.0, units.unit_celsius(), .good),
		cfg_old.max_samples)
	defer {
		unsafe { bad_tsmp.free() }
	}
	bad_tsmp[7] = 0 // invalid ts_source
	_ = j_bad.append(bad_tsmp)!
	mut bad_raw := []u8{len: int(j_bad.size_bytes()), cap: int(j_bad.size_bytes())}
	defer {
		unsafe { bad_raw.free() }
	}
	_ = j_bad.copy_raw_bytes_into(mut bad_raw)!
	if mut z4 := open_spool_memory_from_bytes(bad_raw, cfg_old) {
		z4.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_corrupt_spool
	}

	// File-backed spool open/close/reopen
	tmp_dir := os.temp_dir()
	fpath := tmp_dir + '/flow_telemetry_spool_test.jnl'
	defer {
		unsafe {
			tmp_dir.free()
			fpath.free()
		}
	}
	if os.exists(fpath) {
		os.rm(fpath) or { errors.destroy_error(err) }
	}
	mut sp_file := open_spool_file(fpath, SpoolConfig{
		max_samples:     2
		max_total_bytes: min2
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .buffered_write
		recovery:        .strict_fail
	})!
	_ = sp_file.append(make_sample(9, 1, 1, 100, 15.0, units.unit_celsius(), .good))!
	sp_file.sync()!
	sp_file.close()!

	// Closed spool -> 50203
	if _ := sp_file.append(make_sample(9, 1, 2, 101, 16.0, units.unit_celsius(), .good)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_closed
	}
	sp_file.destroy()

	mut sp_file2 := open_spool_file(fpath, SpoolConfig{
		max_samples:     2
		max_total_bytes: min2
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .buffered_write
		recovery:        .strict_fail
	})!
	defer {
		sp_file2.destroy()
	}
	assert sp_file2.stats().retained == 1
	if os.exists(fpath) {
		os.rm(fpath) or { errors.destroy_error(err) }
	}
}

fn test_telemetry_window_multi_channel_and_policies() {
	// Processing time rejected -> 50201
	if mut ztw := new_telemetry_window(TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .processing_time
			late_policy:        .drop
			nan_policy:         .reject
			size:               10 * time.second
			max_active_windows: 4
		}
	})
	{
		ztw.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}

	mut tw := new_telemetry_window(TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .fail
			nan_policy:         .reject
			size:               10 * time.second
			max_active_windows: 8
		}
	})!
	defer {
		tw.destroy()
	}

	// Same sensor_id=1, different channel_ids (0 and 1) must stay isolated
	assert tw.accept_sample(make_sample(1, 0, 1, 2, 20.0, units.unit_celsius(), .good))! == .accepted
	assert tw.accept_sample(make_sample(1, 0, 2, 6, 303.15, units.unit_kelvin(), .good))! == .accepted
	assert tw.accept_sample(make_sample(1, 1, 3, 4, 80.0, units.unit_celsius(), .good))! == .accepted
	assert tw.accept_sample(make_sample(1, 0, 4, 5, 99.0, units.unit_celsius(), .bad))! == .filtered_quality

	mut wb := tw.advance_watermark(make_ts(10))!
	defer {
		wb.destroy()
	}
	assert wb.len() == 2
	r0 := wb.at(0)!
	r1 := wb.at(1)!
	assert r0.sensor_id == 1 && r0.channel_id == 0 && r0.stats.count() == 2
	assert math.abs(r0.stats.mean()! - 25.0) < 1e-9
	assert r1.sensor_id == 1 && r1.channel_id == 1 && r1.stats.count() == 1
	assert math.abs(r1.stats.mean()! - 80.0) < 1e-9

	// Watermark regression -> 50217
	if mut zwb := tw.advance_watermark(make_ts(5)) {
		zwb.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_watermark_regression
	}

	// Atomic accept_batch with late sample under .fail -> 50214
	mut sb := new_sample_batch(SampleBatchConfig{
		capacity:       2
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		sb.destroy()
	}
	_ = sb.push(make_sample(2, 0, 1, 12, 10.0, units.unit_celsius(), .good))!
	_ = sb.push(make_sample(2, 0, 2, 3, 99.0, units.unit_celsius(), .good))!
	if _ := tw.accept_batch(&sb) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_late_sample
	}
	// First sample in batch must NOT have been committed!
	mut flushed := tw.flush_all()!
	defer {
		flushed.destroy()
	}
	assert flushed.len() == 0
}

fn test_sample_convert_bit_exact_identity() {
	s := make_sample(1, 0, 1, 100, 1e-14, units.unit_celsius(), .good)
	conv := s.convert(units.unit_celsius())!
	assert math.f64_bits(conv.quantity.value()) == math.f64_bits(1e-14)
}

fn test_spool_crash_recovery_reopen_invariants() {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	// Case A: TSMP-only crash (3 records at max_samples: 2, min_spool_bytes(2), .drop_oldest)
	min_b2 := min_spool_bytes(2)!
	cfg2 := SpoolConfig{
		max_samples:     2
		max_total_bytes: min_b2
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut j_a := journal.open_memory(build_spool_journal_config(cfg2))!
	for i := 1; i <= 3; i++ {
		raw_tsmp := encode_tsmp(make_sample(1, 0, u64(i), i64(10 + i), f64(20 + i), units.unit_celsius(),
			.good), cfg2.max_samples)
		_ = j_a.append(raw_tsmp)!
		unsafe { raw_tsmp.free() }
	}
	mut raw_a := []u8{len: int(j_a.size_bytes()), cap: int(j_a.size_bytes())}
	defer {
		unsafe { raw_a.free() }
	}
	_ = j_a.copy_raw_bytes_into(mut raw_a)!
	j_a.destroy()

	mut sp_a := open_spool_memory_from_bytes(raw_a, cfg2)!
	defer {
		sp_a.destroy()
	}
	st_a := sp_a.stats()
	assert st_a.retained == 2
	assert st_a.dropped_oldest == 1
	mut cur_a := sp_a.replay_unacked()!
	defer {
		cur_a.destroy()
	}
	s_a1, ok_a1 := cur_a.next(&bg, mut sp_a)!
	assert ok_a1 && s_a1.sample.seq == 2
	s_a2, ok_a2 := cur_a.next(&bg, mut sp_a)!
	assert ok_a2 && s_a2.sample.seq == 3
	_, ok_a3 := cur_a.next(&bg, mut sp_a)!
	assert !ok_a3
	// Two more successive .drop_oldest appends must succeed (headroom restored!)
	m4 := sp_a.append(make_sample(1, 0, 4, 14, 24.0, units.unit_celsius(), .good))!
	assert m4.status == .dropped_oldest
	m5 := sp_a.append(make_sample(1, 0, 5, 15, 25.0, units.unit_celsius(), .good))!
	assert m5.status == .dropped_oldest

	// Case B: TSPM-before-compact crash (max_samples: 1, 2 TSMP + TSPM(floor_seq=2, dropped_oldest=1))
	min_b1 := min_spool_bytes(1)!
	cfg1 := SpoolConfig{
		max_samples:     1
		max_total_bytes: min_b1
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut j_b := journal.open_memory(build_spool_journal_config(cfg1))!
	for i := 1; i <= 2; i++ {
		raw_tsmp := encode_tsmp(make_sample(1, 0, u64(i), i64(10 + i), f64(20 + i), units.unit_celsius(),
			.good), cfg1.max_samples)
		_ = j_b.append(raw_tsmp)!
		unsafe { raw_tsmp.free() }
	}
	raw_tspm := encode_tspm(SpoolMetaPayload{
		floor_seq:      2
		dropped_oldest: 1
	}, units.unit_celsius())
	mut snap_b := j_b.snapshot(raw_tspm)!
	snap_b.destroy()
	unsafe { raw_tspm.free() }
	mut raw_b := []u8{len: int(j_b.size_bytes()), cap: int(j_b.size_bytes())}
	defer {
		unsafe { raw_b.free() }
	}
	_ = j_b.copy_raw_bytes_into(mut raw_b)!
	j_b.destroy()

	mut sp_b := open_spool_memory_from_bytes(raw_b, cfg1)!
	defer {
		sp_b.destroy()
	}
	assert sp_b.stats().retained == 1
	assert sp_b.stats().dropped_oldest == 1
	m_b3 := sp_b.append(make_sample(1, 0, 3, 13, 23.0, units.unit_celsius(), .good))!
	assert m_b3.status == .dropped_oldest

	// Case C: interrupted compact_acked() trailing marker with first_seq == floor_seq at exact min_spool_bytes(1)
	mut sp_c0 := open_spool_memory(cfg1)!
	defer {
		sp_c0.destroy()
	}
	_ = sp_c0.append(make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
	_ = sp_c0.compact_acked()! // embedded JSNP + 1 TSMP = 264 bytes
	raw_tspm_c := encode_tspm(SpoolMetaPayload{
		floor_seq: 1
	}, units.unit_celsius())
	mut snap_c := sp_c0.j.snapshot(raw_tspm_c)! // adds trailing marker (408 bytes) without compact_before
	snap_c.destroy()
	unsafe { raw_tspm_c.free() }
	mut raw_c := []u8{len: int(sp_c0.size_bytes()), cap: int(sp_c0.size_bytes())}
	defer {
		unsafe { raw_c.free() }
	}
	_ = sp_c0.copy_raw_bytes_into(mut raw_c)!
	mut sp_c1 := open_spool_memory_from_bytes(raw_c, cfg1)!
	defer {
		sp_c1.destroy()
	}
	// Reopen finished marker compaction so next .drop_oldest eviction MUST succeed at min_spool_bytes(1)!
	m_c2 := sp_c1.append(make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good))!
	assert m_c2.status == .dropped_oldest

	// Case C2: empty never-used spool interrupted compact_acked() leaves seq==0 marker at exact min_spool_bytes(1)
	mut sp_c20 := open_spool_memory(cfg1)!
	defer {
		sp_c20.destroy()
	}
	raw_tspm_c2 := encode_tspm(SpoolMetaPayload{
		floor_seq: 1
	}, units.unit_celsius())
	mut snap_c2 := sp_c20.j.snapshot(raw_tspm_c2)! // seq==0 marker without compact_before
	snap_c2.destroy()
	unsafe { raw_tspm_c2.free() }
	mut raw_c2 := []u8{len: int(sp_c20.size_bytes()), cap: int(sp_c20.size_bytes())}
	defer {
		unsafe { raw_c2.free() }
	}
	_ = sp_c20.copy_raw_bytes_into(mut raw_c2)!
	mut sp_c21 := open_spool_memory_from_bytes(raw_c2, cfg1)!
	defer {
		sp_c21.destroy()
	}
	// Reopen finished seq==0 marker compaction so 2 appends + eviction MUST succeed at min_spool_bytes(1)!
	m_c21 := sp_c21.append(make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
	assert m_c21.status == .appended
	m_c22 := sp_c21.append(make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good))!
	assert m_c22.status == .dropped_oldest

	// Case D: clean max_samples=2 spool reopened with max_samples=1 under .drop_oldest MUST fail 50201 (not evict!)
	mut sp_d0 := open_spool_memory(cfg2)!
	defer {
		sp_d0.destroy()
	}
	_ = sp_d0.append(make_sample(1, 0, 10, 10, 20.0, units.unit_celsius(), .good))!
	_ = sp_d0.append(make_sample(1, 0, 20, 11, 21.0, units.unit_celsius(), .good))!
	mut raw_d := []u8{len: int(sp_d0.size_bytes()), cap: int(sp_d0.size_bytes())}
	defer {
		unsafe { raw_d.free() }
	}
	_ = sp_d0.copy_raw_bytes_into(mut raw_d)!
	cfg_shrink_old := SpoolConfig{
		max_samples:     1
		max_total_bytes: cfg2.max_total_bytes
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	}
	if mut z_d := open_spool_memory_from_bytes(raw_d, cfg_shrink_old) {
		z_d.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}
	// Reopening at original max_samples=2 confirms both records intact
	mut sp_d_ok := open_spool_memory_from_bytes(raw_d, cfg2)!
	defer {
		sp_d_ok.destroy()
	}
	assert sp_d_ok.stats().retained == 2

	// Case E1: TSMP append fault (after_ops: 1) fences spool and preserves offered/appended/retained
	mut sp_e1 := open_spool_memory(cfg1)!
	defer {
		sp_e1.destroy()
	}
	_ = sp_e1.append(make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
	sp_e1.j.set_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 1 // faults TSMP append itself!
	})!
	if _ := sp_e1.append(make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_io_failed
	}
	st_e1 := sp_e1.stats()
	assert st_e1.offered == 1 && st_e1.appended == 1 && st_e1.retained == 1
	assert sp_e1.fenced
	if _ := sp_e1.append(make_sample(1, 0, 3, 12, 22.0, units.unit_celsius(), .bad)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_io_failed
	}

	// Case E2: .drop_oldest Step 2 TSPM snapshot fault (after_ops: 2) fences spool without leaking counters
	mut sp_e := open_spool_memory(cfg1)!
	defer {
		sp_e.destroy()
	}
	_ = sp_e.append(make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
	sp_e.j.set_fault(pages.FaultSpec{
		kind:      .io_write_error
		lifetime:  .one_shot
		after_ops: 2 // 1st write is TSMP append (succeeds), 2nd write is TSPM snapshot (fails!)
	})!
	if _ := sp_e.append(make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_io_failed
	}
	st_e2 := sp_e.stats()
	assert st_e2.offered == 1 && st_e2.appended == 1 && st_e2.retained == 1
	assert sp_e.fenced
	if _ := sp_e.append(make_sample(1, 0, 3, 12, 22.0, units.unit_celsius(), .bad)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_io_failed
	}
}

fn test_spool_reopen_incompatible_max_samples_and_tspm_checks() {
	// 4-record journal reopened with max_samples: 1 under .fail_fast and .drop_newest -> 50201
	cfg4 := SpoolConfig{
		max_samples:     4
		max_total_bytes: min_spool_bytes(4)!
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut sp4 := open_spool_memory(cfg4)!
	for i := 1; i <= 4; i++ {
		_ = sp4.append(make_sample(1, 0, u64(i), i64(10 + i), 20.0, units.unit_celsius(), .good))!
	}
	mut raw4 := []u8{len: int(sp4.size_bytes()), cap: int(sp4.size_bytes())}
	defer {
		unsafe { raw4.free() }
	}
	_ = sp4.copy_raw_bytes_into(mut raw4)!
	sp4.destroy()

	pols := [LossPolicy.fail_fast, .drop_newest, .drop_oldest]
	defer {
		unsafe { pols.free() }
	}
	for pol in pols {
		bad_cfg := SpoolConfig{
			max_samples:     1
			max_total_bytes: min_spool_bytes(4)!
			canonical_unit:  units.unit_celsius()
			quality_policy:  .good_only
			loss_policy:     pol
			durability:      .memory_only
			recovery:        .strict_fail
		}
		if mut zsp := open_spool_memory_from_bytes(raw4, bad_cfg) {
			zsp.destroy()
			assert false
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			assert code == err_invalid_config
		}
	}

	// Never-used compacted spool unit mismatch -> 50205
	empty_cfg := SpoolConfig{
		max_samples:     2
		max_total_bytes: min_spool_bytes(2)!
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut sp_empty := open_spool_memory(empty_cfg)!
	_ = sp_empty.compact_acked()!
	mut raw_empty := []u8{len: int(sp_empty.size_bytes()), cap: int(sp_empty.size_bytes())}
	defer {
		unsafe { raw_empty.free() }
	}
	_ = sp_empty.copy_raw_bytes_into(mut raw_empty)!
	sp_empty.destroy()

	kelvin_cfg := SpoolConfig{
		max_samples:     2
		max_total_bytes: min_spool_bytes(2)!
		canonical_unit:  units.unit_kelvin()
		quality_policy:  .good_only
		loss_policy:     .fail_fast
		durability:      .memory_only
		recovery:        .strict_fail
	}
	if mut zsp := open_spool_memory_from_bytes(raw_empty, kelvin_cfg) {
		zsp.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_dimension_mismatch
	}

	// CRC-valid impossible TSPM (acked_seq > at_seq and floor_seq > at_seq + 1) -> 50211
	bad_metas := [
		SpoolMetaPayload{
			floor_seq: 1
			acked_seq: 100
		},
		SpoolMetaPayload{
			floor_seq: 5
			acked_seq: 0
		},
		SpoolMetaPayload{
			floor_seq:       2 // impossible: dropped_oldest + acked_compacted == 0 != floor_seq - 1
			acked_seq:       0
			dropped_oldest:  0
			acked_compacted: 0
		},
	]
	defer {
		unsafe { bad_metas.free() }
	}
	for bad_meta in bad_metas {
		mut jb := journal.open_memory(build_spool_journal_config(empty_cfg))!
		raw_tsmp := encode_tsmp(make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good),
			empty_cfg.max_samples)
		_ = jb.append(raw_tsmp)!
		unsafe { raw_tsmp.free() }
		raw_tspm := encode_tspm(bad_meta, units.unit_celsius())
		mut snap := jb.snapshot(raw_tspm)!
		snap.destroy()
		unsafe { raw_tspm.free() }
		mut raw_bad := []u8{len: int(jb.size_bytes()), cap: int(jb.size_bytes())}
		_ = jb.copy_raw_bytes_into(mut raw_bad)!
		jb.destroy()
		if mut zsp := open_spool_memory_from_bytes(raw_bad, empty_cfg) {
			zsp.destroy()
			unsafe { raw_bad.free() }
			assert false
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			unsafe { raw_bad.free() }
			assert code == err_corrupt_spool
		}
	}
}

fn test_spool_cursor_stale_reopen_sync_fence_and_ack() {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	cfg := SpoolConfig{
		max_samples:     2
		max_total_bytes: min_spool_bytes(2)!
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
	m1 := sp.append(make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
	m2 := sp.append(make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good))!

	// Invalid ack_up_to(0), (last+1), and regressive -> 50215 leaving acked_seq unchanged
	bad_seqs := [u64(0), m2.journal_seq + 1]
	defer {
		unsafe { bad_seqs.free() }
	}
	for bad_seq in bad_seqs {
		if _ := sp.ack_up_to(bad_seq) {
			assert false
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			assert code == err_invalid_input
		}
	}
	sp.ack_up_to(m1.journal_seq)!
	assert sp.stats().acked_seq == m1.journal_seq
	if _ := sp.ack_up_to(m1.journal_seq - 1) {
		// m1.journal_seq is 1, so m1.journal_seq - 1 is 0 -> 50215
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_input
	}
	assert sp.stats().acked_seq == m1.journal_seq

	// Ack 1 of 2 without compacting -> replay_unacked yields only 2nd
	mut cur := sp.replay_unacked()!
	defer {
		cur.destroy()
	}
	s_only, has_only := cur.next(&bg, mut sp)!
	assert has_only && s_only.sample.seq == 2

	// Compact acked on full .fail_fast spool -> next append returns .appended
	_ = sp.compact_acked()!
	m3 := sp.append(make_sample(1, 0, 3, 12, 22.0, units.unit_celsius(), .good))!
	assert m3.status == .appended

	// Stale cursor across close + reopen at exact EOF offset -> MUST fail 50216
	mut raw := []u8{len: int(sp.size_bytes()), cap: int(sp.size_bytes())}
	defer {
		unsafe { raw.free() }
	}
	_ = sp.copy_raw_bytes_into(mut raw)!
	sp.close()!
	mut sp2 := open_spool_memory_from_bytes(raw, cfg)!
	defer {
		sp2.destroy()
	}
	if _, _ := cur.next(&bg, mut sp2) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_cursor_invalidated
	}

	// Explicit sync() error fencing (white-box) -> 50212, subsequent append -> 50212
	sp2.j.set_fault(pages.FaultSpec{
		kind:      .io_sync_error
		lifetime:  .one_shot
		after_ops: 1
	})!
	if _ := sp2.sync() {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_io_failed
	}
	if _ := sp2.append(make_sample(1, 0, 4, 13, 23.0, units.unit_celsius(), .good)) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_io_failed
	}
}

fn test_telemetry_window_batch_side_output_and_series_growth() {
	// 1. accept_batch success & wrong-dimension meter batch -> 50205
	mut tw := new_telemetry_window(TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .side_output
			nan_policy:         .reject
			size:               10 * time.second
			max_active_windows: 64
			max_side_output:    16
		}
	})!
	defer {
		tw.destroy()
	}
	mut b_ok := new_sample_batch(SampleBatchConfig{
		capacity:       4
		canonical_unit: units.unit_celsius()
		quality_policy: .accept_all
	})!
	defer {
		b_ok.destroy()
	}
	_ = b_ok.push(make_sample(1, 0, 1, 2, 20.0, units.unit_celsius(), .good))!
	_ = b_ok.push(make_sample(1, 0, 2, 4, 30.0, units.unit_celsius(), .good))!
	_ = b_ok.push(make_sample(1, 0, 3, 5, 99.0, units.unit_celsius(), .bad))!
	rep_ok := tw.accept_batch(&b_ok)!
	assert rep_ok.accepted == 2 && rep_ok.filtered_quality == 1

	mut b_meter := new_sample_batch(SampleBatchConfig{
		capacity:       2
		canonical_unit: units.unit_meter()
		quality_policy: .good_only
	})!
	defer {
		b_meter.destroy()
	}
	_ = b_meter.push(make_sample(1, 0, 1, 2, 1.0, units.unit_meter(), .good))!
	if _ := tw.accept_batch(&b_meter) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_dimension_mismatch
	}

	// Advance watermark to 10s, then test late .side_output & drain_side_output()
	mut wb1 := tw.advance_watermark(make_ts(10))!
	wb1.destroy()
	st_late := tw.accept_sample(make_sample(7, 2, 9, 3, 42.5, units.unit_celsius(), .good))!
	assert st_late == .late_side_output
	mut leb := tw.drain_side_output()!
	defer {
		leb.destroy()
	}
	assert leb.len() == 1
	le0 := leb.at(0)!
	assert le0.sensor_id == 7 && le0.channel_id == 2
	assert le0.event_ns == 3 * i64(time.second)
	assert math.abs(le0.value - 42.5) < 1e-9
	assert unit_bits_equal(le0.unit, units.unit_celsius())

	// 40 distinct (sensor_id, channel_id) series (grows keys past 16!)
	for i := u64(10); i < u64(50); i++ {
		_ = tw.accept_sample(make_sample(i, u32(i % 3), i, 12, f64(i), units.unit_celsius(),
			.good))!
	}
	assert tw.key_count >= 40

	// 2. accept_batch capacity atomicity: max_active_windows: 1 -> 50207, zero state mutation
	mut tw_cap := new_telemetry_window(TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .fail
			nan_policy:         .reject
			size:               10 * time.second
			max_active_windows: 1
		}
	})!
	defer {
		tw_cap.destroy()
	}
	mut b_cap := new_sample_batch(SampleBatchConfig{
		capacity:       2
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		b_cap.destroy()
	}
	_ = b_cap.push(make_sample(1, 0, 1, 2, 10.0, units.unit_celsius(), .good))!
	_ = b_cap.push(make_sample(2, 0, 2, 2, 20.0, units.unit_celsius(), .good))!
	if _ := tw_cap.accept_batch(&b_cap) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_limit_exceeded
	}
	mut fl_cap := tw_cap.flush_all()!
	defer {
		fl_cap.destroy()
	}
	assert fl_cap.len() == 0
	assert tw_cap.stats().window_stats.accepted == 0

	// 3. Late .drop does NOT grow tw.key_count for unseen sensors
	mut tw_drop := new_telemetry_window(TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .tumbling
			clock_domain:       .event_time
			late_policy:        .drop
			nan_policy:         .reject
			size:               10 * time.second
			max_active_windows: 8
		}
	})!
	defer {
		tw_drop.destroy()
	}
	mut wb_drop := tw_drop.advance_watermark(make_ts(20))!
	wb_drop.destroy()
	st_drop := tw_drop.accept_sample(make_sample(999, 1, 1, 5, 10.0, units.unit_celsius(), .good))!
	assert st_drop == .late_dropped
	assert tw_drop.key_count == 0

	// 3b. Late .drop via accept_batch also does NOT intern unseen dropped sensors (all-late + mixed).
	mut b_late_only := new_sample_batch(SampleBatchConfig{
		capacity:       4
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		b_late_only.destroy()
	}
	_ = b_late_only.push(make_sample(1001, 0, 1, 3, 12.0, units.unit_celsius(), .good))!
	_ = b_late_only.push(make_sample(1002, 1, 2, 7, 14.0, units.unit_celsius(), .good))!
	rep_lo := tw_drop.accept_batch(&b_late_only)!
	assert rep_lo.accepted == 0 && rep_lo.late_dropped == 2
	assert tw_drop.key_count == 0

	mut b_mixed := new_sample_batch(SampleBatchConfig{
		capacity:       4
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		b_mixed.destroy()
	}
	_ = b_mixed.push(make_sample(1003, 0, 1, 4, 15.0, units.unit_celsius(), .good))!
	_ = b_mixed.push(make_sample(1004, 2, 2, 25, 22.0, units.unit_celsius(), .good))!
	rep_mx := tw_drop.accept_batch(&b_mixed)!
	assert rep_mx.accepted == 1 && rep_mx.late_dropped == 1
	assert tw_drop.key_count == 1
	mut fl_mx := tw_drop.flush_all()!
	defer {
		fl_mx.destroy()
	}
	assert fl_mx.len() == 1
	mx_res := fl_mx.at(0)!
	assert mx_res.sensor_id == 1004 && mx_res.channel_id == 2

	// 4. Mixed sliding .side_output in accept_batch: report.accepted == 1 AND report.late_side_output == 1
	mut tw_sl := new_telemetry_window(TelemetryWindowConfig{
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
		window_config:  window.WindowConfig{
			kind:               .sliding
			clock_domain:       .event_time
			late_policy:        .side_output
			nan_policy:         .reject
			size:               10 * time.second
			slide:              5 * time.second
			max_active_windows: 8
			max_side_output:    8
		}
	})!
	defer {
		tw_sl.destroy()
	}
	mut wb_sl := tw_sl.advance_watermark(make_ts(10))!
	wb_sl.destroy()
	mut b_sl := new_sample_batch(SampleBatchConfig{
		capacity:       2
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		b_sl.destroy()
	}
	// At ts=7s with size=10s, slide=5s: panes are [0,10) (late vs wm=10s!) and [5,15) (on-time!)
	_ = b_sl.push(make_sample(1, 0, 1, 7, 25.0, units.unit_celsius(), .good))!
	rep_sl := tw_sl.accept_batch(&b_sl)!
	assert rep_sl.accepted == 1
	assert rep_sl.late_side_output == 1
}

fn test_sensor_ref_read_into_batch_limits() {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	mut samples := [
		make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .bad),
		make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good),
		make_sample(1, 0, 3, 12, 22.0, units.unit_celsius(), .good),
	]
	defer {
		unsafe { samples.free() }
	}
	mut ss := new_slice_sensor(samples)
	sref := ss.as_sensor_ref()
	mut b := new_sample_batch(SampleBatchConfig{
		capacity:       4
		canonical_unit: units.unit_celsius()
		quality_policy: .good_only
	})!
	defer {
		b.destroy()
	}

	// max_reads: 0 -> 50215
	if _ := sref.read_into_batch(mut bg, mut b, 0) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_input
	}

	// max_reads: 1 reads 1 (.bad), !reached_eof, filtered_quality_count == 1
	r1 := sref.read_into_batch(mut bg, mut b, 1)!
	assert r1.read_count == 1 && !r1.reached_eof
	assert b.filtered_quality_count() == 1
	assert b.len() == 0

	// max_reads: 1 reads 1 (.good), !reached_eof
	r2 := sref.read_into_batch(mut bg, mut b, 1)!
	assert r2.read_count == 1 && r2.accepted_count == 1 && !r2.reached_eof
	assert b.len() == 1
}
