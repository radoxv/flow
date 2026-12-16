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

fn test_ac49_gorilla_v2_codec_bit_exact_fallback_seek_and_corruption() {
	// 1. Config & input validation fail closed
	one_ts := [i64(1)]
	one_val := [1.0]
	defer {
		unsafe {
			one_ts.free()
			one_val.free()
		}
	}
	if mut b0 := encode_gorilla_block(one_ts, one_val, GorillaConfig{
		restart_interval: 0
		fallback_policy:  .auto_raw
	})
	{
		b0.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}
	if mut b1 := encode_gorilla_block(one_ts, one_val, GorillaConfig{
		restart_interval: 64
		fallback_policy:  .unset
	})
	{
		b1.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}
	empty_ts := []i64{}
	empty_vals := []f64{}
	cfg := GorillaConfig{
		restart_interval: 16
		fallback_policy:  .auto_raw
	}
	if mut be := encode_gorilla_block(empty_ts, empty_vals, cfg) {
		be.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_input
	}

	// 2. Bit-exact IEEE-754 u64 roundtrip: +0.0, -0.0, +Inf, -Inf, subnormals, custom NaN payloads,
	//    and extreme alternating min_i64 / max_i64 timestamps under BOTH .force_gorilla and .auto_raw!
	special_ts := [min_i64, max_i64, min_i64, i64(-1), i64(0), i64(1), max_i64 - 1, max_i64]
	special_bits := [
		u64(0x0000_0000_0000_0000), // +0.0
		u64(0x8000_0000_0000_0000), // -0.0
		u64(0x7ff0_0000_0000_0000), // +Inf
		u64(0xfff0_0000_0000_0000), // -Inf
		u64(0x7ff8_0000_1234_5678), // quiet NaN with payload
		u64(0xfff8_abcd_0000_0001), // negative quiet NaN with payload
		u64(0x7ff0_0000_0000_0001), // signaling NaN pattern
		u64(0x0000_0000_0000_0001), // smallest positive subnormal
	]
	mut special_vals := []f64{len: special_bits.len, cap: special_bits.len}
	for i := 0; i < special_bits.len; i++ {
		special_vals[i] = math.f64_from_bits(special_bits[i])
	}
	defer {
		unsafe {
			special_ts.free()
			special_bits.free()
			special_vals.free()
		}
	}

	pols := [GorillaFallbackPolicy.force_gorilla, .auto_raw, .force_raw]
	defer {
		unsafe { pols.free() }
	}
	for pol in pols {
		c := GorillaConfig{
			restart_interval: 4
			fallback_policy:  pol
		}
		mut blk := encode_gorilla_block(special_ts, special_vals, c)!
		mut raw := []u8{len: blk.len(), cap: blk.len()}
		_ = blk.copy_into(mut raw)!
		mut dec := decode_gorilla_block(raw)!
		assert dec.len() == special_ts.len
		tv := dec.timestamps_ns_view()!
		vv := dec.values_view()!
		for i := 0; i < special_ts.len; i++ {
			assert tv.at(i)! == special_ts[i]
			assert math.f64_bits(vv.at(i)!) == special_bits[i]
		}
		dec.destroy()
		blk.destroy()
		unsafe { raw.free() }
	}

	// 3. Regular telemetry compresses strongly under .gorilla and seeks cleanly via restart directory
	n := 256
	mut reg_ts := []i64{len: n, cap: n}
	mut reg_vals := []f64{len: n, cap: n}
	for i := 0; i < n; i++ {
		reg_ts[i] = i64(1_700_000_000 + i) * i64(time.second)
		reg_vals[i] = 20.0 + f64(i / 8) * 0.25
	}
	defer {
		unsafe {
			reg_ts.free()
			reg_vals.free()
		}
	}
	mut reg_blk := encode_gorilla_block(reg_ts, reg_vals, cfg)!
	defer {
		reg_blk.destroy()
	}
	assert reg_blk.header().encoding == .gorilla
	assert reg_blk.header().monotonic_ts
	assert reg_blk.header().restart_count == n / 16
	assert reg_blk.len() < (n * 16) / 5 // >5x compression on regular series
	mut reg_raw := []u8{len: reg_blk.len(), cap: reg_blk.len()}
	defer {
		unsafe { reg_raw.free() }
	}
	_ = reg_blk.copy_into(mut reg_raw)!

	mut s_ts := []i64{len: n, cap: n}
	mut s_vals := []f64{len: n, cap: n}
	defer {
		unsafe {
			s_ts.free()
			s_vals.free()
		}
	}
	got_idx := seek_gorilla_index_into(reg_raw, 195, mut s_ts, mut s_vals)!
	assert got_idx == n - 195
	for i := 0; i < got_idx; i++ {
		assert s_ts[i] == reg_ts[195 + i]
		assert math.f64_bits(s_vals[i]) == math.f64_bits(reg_vals[195 + i])
	}
	got_ts := seek_gorilla_timestamp_into(reg_raw, reg_ts[195], mut s_ts, mut s_vals)!
	assert got_ts == n - 195
	assert s_ts[0] == reg_ts[195]
	// Timestamp beyond last_ts_ns returns 0
	assert seek_gorilla_timestamp_into(reg_raw, reg_ts[n - 1] + 1, mut s_ts, mut s_vals)! == 0

	// 3b. Duplicate timestamps straddling multiple restart boundaries (H1 regression!)
	dup_ts := [i64(1), 2, 5, 5, 5, 5, 5, 5, 6, 7]
	dup_vals := [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
	defer {
		unsafe {
			dup_ts.free()
			dup_vals.free()
		}
	}
	dup_pols := [GorillaFallbackPolicy.force_gorilla, .force_raw]
	defer {
		unsafe { dup_pols.free() }
	}
	for dp in dup_pols {
		mut dblk := encode_gorilla_block(dup_ts, dup_vals, GorillaConfig{
			restart_interval: 4
			fallback_policy:  dp
		})!
		mut draw := []u8{len: dblk.len(), cap: dblk.len()}
		_ = dblk.copy_into(mut draw)!
		mut dt_out := []i64{len: dup_ts.len, cap: dup_ts.len}
		mut dv_out := []f64{len: dup_ts.len, cap: dup_ts.len}
		got_dup := seek_gorilla_timestamp_into(draw, 5, mut dt_out, mut dv_out)!
		assert got_dup == 8
		for i := 0; i < got_dup; i++ {
			assert dt_out[i] == dup_ts[2 + i]
			assert math.f64_bits(dv_out[i]) == math.f64_bits(dup_vals[2 + i])
		}
		unsafe {
			dt_out.free()
			dv_out.free()
			draw.free()
		}
		dblk.destroy()
	}

	// 4. Random incompressible block automatically falls back to .raw under .auto_raw
	mut inc_ts := []i64{len: 128, cap: 128}
	mut inc_vals := []f64{len: 128, cap: 128}
	mut s_rng := u64(0x9e3779b97f4a7c15)
	for i := 0; i < 128; i++ {
		s_rng = s_rng * u64(6364136223846793005) + u64(1442695040888963407)
		inc_ts[i] = i64(s_rng)
		s_rng = s_rng * u64(6364136223846793005) + u64(1442695040888963407)
		inc_vals[i] = math.f64_from_bits(s_rng)
	}
	defer {
		unsafe {
			inc_ts.free()
			inc_vals.free()
		}
	}
	mut inc_blk := encode_gorilla_block(inc_ts, inc_vals, cfg)!
	defer {
		inc_blk.destroy()
	}
	assert inc_blk.header().encoding == .raw
	assert inc_blk.len() == gorilla_raw_block_bytes(128)!

	// 5. Corruption fail-closed (50211): bit flips, truncation, bad magic
	flip_offsets := [0, 4, 6, 7, 12, 20, gorilla_header_bytes, reg_raw.len - 1]
	defer {
		unsafe { flip_offsets.free() }
	}
	for off in flip_offsets {
		reg_raw[off] ^= 0xff
		if mut zd := decode_gorilla_block(reg_raw) {
			zd.destroy()
			reg_raw[off] ^= 0xff
			assert false
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			reg_raw[off] ^= 0xff
			assert code == err_corrupt_spool
		}
	}
	trunc := unsafe { reg_raw[0..reg_raw.len - 1] }
	if mut zd := decode_gorilla_block(trunc) {
		zd.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_corrupt_spool
	}
}

fn test_ac49_tsmb_v2_and_spool_v1_backward_compat_and_finite_contract() {
	mut bg := bctx.background()
	defer {
		bg.destroy()
	}
	gcfg := GorillaConfig{
		restart_interval: 16
		fallback_policy:  .auto_raw
	}

	// 1. Standalone v1 TSMP backward-compatible decode + v2 TSMB heterogeneous civil metadata roundtrip
	s_v1 := make_sample(7, 2, 10, 500, 23.5, units.unit_celsius(), .good)
	raw_v1 := encode_tsmp(s_v1, 4)
	defer {
		unsafe { raw_v1.free() }
	}
	mut dec_v1 := decode_sample_block(raw_v1, units.unit_celsius())!
	defer {
		dec_v1.destroy()
	}
	assert dec_v1.len() == 1
	got_v1 := dec_v1.at(0)!
	assert got_v1.sensor_id == 7 && got_v1.channel_id == 2 && got_v1.seq == 10
	assert math.f64_bits(got_v1.quantity.value()) == math.f64_bits(23.5)

	// Heterogeneous civil metadata + mixed Kelvin/Celsius units -> normalized to Celsius
	ts_a := clock.new_timestamp(1_700_000_000, 123_456_789, 120, .fixed_offset, 9, .system_utc)!
	ts_b := clock.new_timestamp(1_700_000_010, 987_654_321, -300, .fixed_offset, 6, .manual)!
	het := [
		new_sample(11, 1, 100, ts_a, units.new_quantity(20.0, units.unit_celsius())!, .good)!,
		new_sample(12, 3, 250, ts_b, units.new_quantity(303.15, units.unit_kelvin())!, .uncertain)!,
	]
	defer {
		unsafe { het.free() }
	}
	mut blk_het := encode_sample_block_v2(het, units.unit_celsius(), gcfg)!
	defer {
		blk_het.destroy()
	}
	assert blk_het.sample_count() == 2
	assert blk_het.gorilla_header().count == 2
	assert blk_het.gorilla_header().monotonic_ts
	mut blk_raw_enc := encode_sample_block_v2(het, units.unit_celsius(), GorillaConfig{
		restart_interval: 16
		fallback_policy:  .force_raw
	})!
	assert blk_raw_enc.gorilla_header().encoding == .raw
	blk_raw_enc.destroy()
	mut raw_het := []u8{len: blk_het.len(), cap: blk_het.len()}
	defer {
		unsafe { raw_het.free() }
	}
	_ = blk_het.copy_into(mut raw_het)!
	mut dec_het := decode_sample_block(raw_het, units.unit_celsius())!
	defer {
		dec_het.destroy()
	}
	assert dec_het.len() == 2
	h0 := dec_het.at(0)!
	h1 := dec_het.at(1)!
	assert h0.sensor_id == 11 && h0.channel_id == 1 && h0.seq == 100
	assert h0.ts.offset_minutes() == 120 && h0.ts.source() == .system_utc && h0.ts.frac_digits() == 9
	assert h1.sensor_id == 12 && h1.channel_id == 3 && h1.seq == 250 && h1.quality == .uncertain
	assert h1.ts.offset_minutes() == -300 && h1.ts.source() == .manual && h1.ts.frac_digits() == 6
	assert math.abs(h1.quantity.value() - 30.0) < 1e-9

	// 2. Finite-value contract separation: crafted TSMB carrying a valid TSGB block with NaN MUST fail 50211!
	nan_ts := [i64(1_000_000_000)]
	nan_vals := [math.f64_from_bits(u64(0x7ff8_0000_1234_5678))]
	defer {
		unsafe {
			nan_ts.free()
			nan_vals.free()
		}
	}
	mut nan_tsgb := encode_gorilla_block(nan_ts, nan_vals, GorillaConfig{
		restart_interval: 16
		fallback_policy:  .force_raw
	})!
	defer {
		nan_tsgb.destroy()
	}
	mut nan_graw := []u8{len: nan_tsgb.len(), cap: nan_tsgb.len()}
	defer {
		unsafe { nan_graw.free() }
	}
	_ = nan_tsgb.copy_into(mut nan_graw)!
	// Craft valid TSMB header + uniform meta + seq + qual + nan_tsgb + valid CRC32C
	t_len := spool_block_header_bytes + tsmb_meta_entry_bytes + 8 + 1 + nan_graw.len
	mut crafted := []u8{len: t_len, cap: t_len}
	defer {
		unsafe { crafted.free() }
	}
	crafted[0] = spool_block_magic[0]
	crafted[1] = spool_block_magic[1]
	crafted[2] = spool_block_magic[2]
	crafted[3] = spool_block_magic[3]
	write_u16_le(mut crafted, 4, spool_block_format_version)
	crafted[6] = tsmb_flag_uniform_meta | tsmb_flag_unit_stride_seq
	write_u32_le(mut crafted, 8, 1)
	write_u32_le(mut crafted, 12, 0)
	write_unit_fields(mut crafted, 16, units.unit_celsius())
	write_u32_le(mut crafted, 40, u32(nan_graw.len))
	write_sample_meta(mut crafted, spool_block_header_bytes, s_v1)
	write_u64_le(mut crafted, spool_block_header_bytes + tsmb_meta_entry_bytes, 1)
	crafted[spool_block_header_bytes + tsmb_meta_entry_bytes + 8] = u8(1)
	g_dst_off := spool_block_header_bytes + tsmb_meta_entry_bytes + 9
	for i := 0; i < nan_graw.len; i++ {
		crafted[g_dst_off + i] = nan_graw[i]
	}
	write_u32_le(mut crafted, 44, tsmb_compute_crc32c(crafted))
	if mut z_nan := decode_sample_block(crafted, units.unit_celsius()) {
		z_nan.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_corrupt_spool
	}

	// 3. Mixed v1 TSMP + v2 TSMB TelemetrySpool reopen, unified replay, ack/compact, and cursor invalidation
	cfg_v1 := SpoolConfig{
		max_samples:     4
		max_total_bytes: min_spool_bytes(4)!
		canonical_unit:  units.unit_celsius()
		quality_policy:  .good_only
		loss_policy:     .drop_oldest
		durability:      .memory_only
		recovery:        .strict_fail
	}
	mut sp1 := open_spool_memory(cfg_v1)!
	_ = sp1.append(make_sample(1, 0, 1, 10, 20.0, units.unit_celsius(), .good))!
	_ = sp1.append(make_sample(1, 0, 2, 11, 21.0, units.unit_celsius(), .good))!
	mut v1_bytes := []u8{len: int(sp1.size_bytes()), cap: int(sp1.size_bytes())}
	defer {
		unsafe { v1_bytes.free() }
	}
	_ = sp1.copy_raw_bytes_into(mut v1_bytes)!
	sp1.destroy()

	bcfg := SpoolBlockConfig{
		max_records:       4
		max_block_samples: 64
		max_block_bytes:   2048
		max_total_bytes:   min_block_spool_bytes(4, 2048)!
		canonical_unit:    units.unit_celsius()
		quality_policy:    .good_only
		loss_policy:       .drop_oldest
		durability:        .memory_only
		recovery:          .strict_fail
		gorilla:           gcfg
	}
	// Reopen legacy v1 journal under v2 block-enabled spool
	mut sp2 := open_block_spool_memory_from_bytes(v1_bytes, bcfg)!
	defer {
		sp2.destroy()
	}
	assert sp2.stats().retained == 2
	// Append a v2 Gorilla block of 8 samples (with 1 bad filtered out -> 7 stored)
	mut batch_v2 := []Sample{cap: 8}
	defer {
		unsafe { batch_v2.free() }
	}
	for i := 0; i < 7; i++ {
		batch_v2 << make_sample(1, 0, u64(10 + i), i64(20 + i), 25.0 + f64(i) * 0.5,
			units.unit_celsius(), .good)
	}
	batch_v2 << make_sample(1, 0, 99, 28, 99.0, units.unit_celsius(), .bad)
	m_blk := sp2.append_block(batch_v2)!
	assert m_blk.status == .appended && m_blk.journal_seq == 3
	st_blk := sp2.stats()
	assert st_blk.retained == 3 && st_blk.offered == 1 && st_blk.appended == 1
		&& st_blk.filtered_quality == 0

	// All-filtered block increments offered & filtered_quality by 1 (record-consistent conservation)
	only_bad := [make_sample(1, 0, 199, 29, 99.0, units.unit_celsius(), .bad)]
	defer {
		unsafe { only_bad.free() }
	}
	m_bad := sp2.append_block(only_bad)!
	assert m_bad.status == .filtered_quality
	st_after_bad := sp2.stats()
	assert st_after_bad.offered == st_after_bad.appended + st_after_bad.filtered_quality +
		st_after_bad.dropped_newest + st_after_bad.rejected_full

	// Unified SpoolCursor replays 2 v1 TSMP samples + 7 v2 TSMB samples = 9 total,
	// with exact record_complete boundaries (true on v1, false on non-final v2, true on final v2)!
	mut cur := sp2.replay_unacked()!
	defer {
		cur.destroy()
	}
	mut got_seqs := []u64{cap: 10}
	defer {
		unsafe { got_seqs.free() }
	}
	for {
		item, has := cur.next(&bg, mut sp2)!
		if !has {
			break
		}
		got_seqs << item.sample.seq
		if item.journal_seq <= 2 {
			assert item.record_complete
		} else if item.sample.seq < 16 {
			assert !item.record_complete
		} else {
			assert item.record_complete
		}
	}
	assert got_seqs.len == 9
	assert got_seqs[0] == 1 && got_seqs[1] == 2 && got_seqs[2] == 10 && got_seqs[8] == 16

	// H2 + M1 regressions: wrong-spool next() preserves pending block; ack_up_to discards pending block!
	sp2.ack_up_to(2)!
	_ = sp2.compact_acked()!
	mut other_sp := open_block_spool_memory(bcfg)!
	defer {
		other_sp.destroy()
	}
	mut mid_cur := sp2.replay_unacked()!
	defer {
		mid_cur.destroy()
	}
	first_blk_item, has_first := mid_cur.next(&bg, mut sp2)!
	assert has_first && first_blk_item.sample.seq == 10 && !first_blk_item.record_complete
	// Wrong spool fails 50216 WITHOUT destroying mid_cur's pending block
	if _, _ := mid_cur.next(&bg, mut other_sp) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_cursor_invalidated
	}
	// Retrying on the owning spool yields the next sample (seq 11) intact!
	second_blk_item, has_second := mid_cur.next(&bg, mut sp2)!
	assert has_second && second_blk_item.sample.seq == 11 && !second_blk_item.record_complete
	// Calling ack_up_to(3) without compacting immediately suppresses remaining samples in block 3!
	sp2.ack_up_to(3)!
	_, has_after_ack := mid_cur.next(&bg, mut sp2)!
	assert !has_after_ack

	// Compaction still invalidates open cursors with 50216
	_ = sp2.compact_acked()!
	if _, _ := mid_cur.next(&bg, mut sp2) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_cursor_invalidated
	}

	// M2 & M3 config/reopen guards: unusable max_block_bytes (<134 raw / <142 gorilla) & shrunk max_block_samples
	if mut z_small := open_block_spool_memory(SpoolBlockConfig{
		max_records:       2
		max_block_samples: 4
		max_block_bytes:   80
		max_total_bytes:   4096
		canonical_unit:    units.unit_celsius()
		quality_policy:    .good_only
		loss_policy:       .fail_fast
		durability:        .memory_only
		recovery:          .strict_fail
		gorilla:           gcfg
	})
	{
		z_small.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}
	mut sp_m2 := open_block_spool_memory(bcfg)!
	_ = sp_m2.append_block(batch_v2)!
	mut raw_m2 := []u8{len: int(sp_m2.size_bytes()), cap: int(sp_m2.size_bytes())}
	defer {
		unsafe { raw_m2.free() }
	}
	_ = sp_m2.copy_raw_bytes_into(mut raw_m2)!
	sp_m2.destroy()
	if mut z_m2 := open_block_spool_memory_from_bytes(raw_m2, SpoolBlockConfig{
		max_records:       4
		max_block_samples: 2
		max_block_bytes:   2048
		max_total_bytes:   min_block_spool_bytes(4, 2048)!
		canonical_unit:    units.unit_celsius()
		quality_policy:    .good_only
		loss_policy:       .drop_oldest
		durability:        .memory_only
		recovery:          .strict_fail
		gorilla:           gcfg
	})
	{
		z_m2.destroy()
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_invalid_config
	}
}
