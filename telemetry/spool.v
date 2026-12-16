module telemetry

import base.clock
import base.context as bctx
import base.errors
import flow.window
import kernels.units
import math
import memory
import storage.journal
import storage.pages
import sync.stdatomic
import tasks.byteio

struct SpoolInstanceCounter {
mut:
	next u64 = 1
}

const spool_instance_counter = SpoolInstanceCounter{}

fn next_spool_instance_id() !u64 {
	ptr := unsafe { &u64(&spool_instance_counter.next) }
	for {
		cur := stdatomic.load_u64(ptr)
		if cur == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'spool instance id overflow')
		}
		if stdatomic.compare_and_swap_u64(ptr, cur, cur + 1) {
			return cur
		}
	}
	return 0
}

// min_spool_bytes returns the minimum max_total_bytes required to store max_samples
// and perform append-before-compact .drop_oldest evictions safely.
pub fn min_spool_bytes(max_samples int) !u64 {
	if max_samples <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_samples must be positive')
	}
	prod := memory.checked_mul_u64(116, u64(max_samples)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'spool size overflow')
	}
	total := memory.checked_add_u64(408, prod) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'spool size overflow')
	}
	return total
}

// SpoolConfig configures a TelemetrySpool backed by storage.journal.
pub struct SpoolConfig {
pub:
	max_samples     int
	max_total_bytes u64
	canonical_unit  units.Unit
	quality_policy  QualityPolicy
	loss_policy     LossPolicy
	durability      pages.DurabilityMode
	recovery        journal.RecoveryMode
}

// validate verifies all SpoolConfig fields and byte headroom bounds.
pub fn (c SpoolConfig) validate() ! {
	if c.max_samples <= 0 || u64(c.max_samples) > u64(max_u32) || !c.canonical_unit.is_valid()
		|| c.quality_policy == .unset || c.loss_policy == .unset || c.durability == .unset
		|| c.recovery == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid spool configuration')
	}
	min_bytes := min_spool_bytes(c.max_samples)!
	if c.max_total_bytes < min_bytes || c.max_total_bytes > u64(max_int) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_total_bytes outside valid range')
	}
}

// SpoolMeta describes the outcome of TelemetrySpool.append.
pub struct SpoolMeta {
pub:
	status      SpoolAppendStatus
	journal_seq u64
	synced      bool
}

// SpoolStats reports cumulative session and durable spool accounting counters.
pub struct SpoolStats {
pub:
	offered          u64
	appended         u64
	retained         u64
	filtered_quality u64
	dropped_newest   u64
	dropped_oldest   u64
	rejected_full    u64
	floor_seq        u64
	acked_seq        u64
	acked_compacted  u64
}

// SpooledSample pairs a journal sequence number with its decoded Sample.
// record_complete is true for every v1 TSMP single-sample record and for the
// final sample of a v2 TSMB block; callers must call ack_up_to(journal_seq)
// only after processing a sample with record_complete == true.
pub struct SpooledSample {
pub:
	journal_seq     u64
	sample          Sample
	record_complete bool
}

fn write_u16_le(mut dst []u8, off int, v u16) {
	dst[off] = u8(v & u16(0xff))
	dst[off + 1] = u8((v >> 8) & u16(0xff))
}

fn write_u32_le(mut dst []u8, off int, v u32) {
	dst[off] = u8(v & u32(0xff))
	dst[off + 1] = u8((v >> 8) & u32(0xff))
	dst[off + 2] = u8((v >> 16) & u32(0xff))
	dst[off + 3] = u8((v >> 24) & u32(0xff))
}

fn write_u64_le(mut dst []u8, off int, v u64) {
	for i in 0 .. 8 {
		dst[off + i] = u8((v >> u64(i * 8)) & u64(0xff))
	}
}

fn read_u16_le(src []u8, off int) u16 {
	return u16(src[off]) | (u16(src[off + 1]) << 8)
}

fn read_u32_le(src []u8, off int) u32 {
	return u32(src[off]) | (u32(src[off + 1]) << 8) | (u32(src[off + 2]) << 16) | (u32(src[off + 3]) << 24)
}

fn read_u64_le(src []u8, off int) u64 {
	mut v := u64(0)
	for i in 0 .. 8 {
		v |= u64(src[off + i]) << u64(i * 8)
	}
	return v
}

fn quality_to_u8(q SampleQuality) u8 {
	return match q {
		.good { u8(1) }
		.uncertain { u8(2) }
		.bad { u8(3) }
		.unset { u8(0) }
	}
}

fn u8_to_quality(v u8) !SampleQuality {
	return match v {
		1 { SampleQuality.good }
		2 { SampleQuality.uncertain }
		3 { SampleQuality.bad }
		else { errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMP quality byte') }
	}
}

fn time_source_to_u8(src clock.TimeSource) u8 {
	return match src {
		.system_utc { u8(1) }
		.system_local { u8(2) }
		.manual { u8(3) }
		.unset { u8(0) }
	}
}

fn u8_to_time_source(v u8) !clock.TimeSource {
	return match v {
		1 { clock.TimeSource.system_utc }
		2 { clock.TimeSource.system_local }
		3 { clock.TimeSource.manual }
		else { errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMP time source byte') }
	}
}

fn offset_kind_to_u8(k clock.OffsetKind) u8 {
	return match k {
		.utc_z { u8(0) }
		.fixed_offset { u8(1) }
		.unknown_local { u8(2) }
	}
}

fn u8_to_offset_kind(v u8) !clock.OffsetKind {
	return match v {
		0 { clock.OffsetKind.utc_z }
		1 { clock.OffsetKind.fixed_offset }
		2 { clock.OffsetKind.unknown_local }
		else { errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMP offset kind byte') }
	}
}

fn write_unit_fields(mut dst []u8, off int, u units.Unit) {
	dim := u.dimension()
	dst[off] = u8(dim.length)
	dst[off + 1] = u8(dim.mass)
	dst[off + 2] = u8(dim.time)
	dst[off + 3] = u8(dim.current)
	dst[off + 4] = u8(dim.temperature)
	dst[off + 5] = u8(dim.amount)
	dst[off + 6] = u8(dim.luminous)
	dst[off + 7] = u8(dim.information)
	write_u64_le(mut dst, off + 8, math.f64_bits(u.scale()))
	write_u64_le(mut dst, off + 16, math.f64_bits(u.offset()))
}

fn decode_unit_fields(raw []u8, off int) !units.Unit {
	dim := units.Dimension{
		length:      i8(raw[off])
		mass:        i8(raw[off + 1])
		time:        i8(raw[off + 2])
		current:     i8(raw[off + 3])
		temperature: i8(raw[off + 4])
		amount:      i8(raw[off + 5])
		luminous:    i8(raw[off + 6])
		information: i8(raw[off + 7])
	}
	scale := math.f64_from_bits(read_u64_le(raw, off + 8))
	offset := math.f64_from_bits(read_u64_le(raw, off + 16))
	return units.new_unit(dim, scale, offset) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_spool, .corrupt, 'corrupt unit in spool payload')
	}
}

fn unit_bits_equal(a units.Unit, b units.Unit) bool {
	return a.is_valid() && b.is_valid() && a.dimension().equals(b.dimension())
		&& math.f64_bits(a.scale()) == math.f64_bits(b.scale())
		&& math.f64_bits(a.offset()) == math.f64_bits(b.offset())
}

fn encode_tsmp(s Sample, max_samples int) []u8 {
	mut out := []u8{len: spool_sample_bytes, cap: spool_sample_bytes}
	out[0] = spool_sample_magic[0]
	out[1] = spool_sample_magic[1]
	out[2] = spool_sample_magic[2]
	out[3] = spool_sample_magic[3]
	write_u16_le(mut out, 4, spool_format_version)
	out[6] = quality_to_u8(s.quality)
	out[7] = time_source_to_u8(s.ts.source())
	write_u64_le(mut out, 8, s.sensor_id)
	write_u32_le(mut out, 16, s.channel_id)
	write_u32_le(mut out, 20, u32(max_samples))
	write_u64_le(mut out, 24, s.seq)
	write_u64_le(mut out, 32, u64(s.ts.unix_seconds()))
	write_u32_le(mut out, 40, u32(s.ts.nanoseconds()))
	write_u16_le(mut out, 44, u16(i16(s.ts.offset_minutes())))
	out[46] = offset_kind_to_u8(s.ts.offset_kind())
	out[47] = s.ts.frac_digits()
	write_u64_le(mut out, 48, math.f64_bits(s.quantity.value()))
	write_unit_fields(mut out, 56, s.quantity.unit())
	return out
}

fn decode_tsmp(raw []u8, expected_unit units.Unit, expected_max_samples int) !Sample {
	if raw.len != spool_sample_bytes {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMP payload length')
	}
	if raw[0] != spool_sample_magic[0] || raw[1] != spool_sample_magic[1]
		|| raw[2] != spool_sample_magic[2] || raw[3] != spool_sample_magic[3] {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMP magic')
	}
	if read_u16_le(raw, 4) != spool_format_version {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'unsupported TSMP version')
	}
	qual := u8_to_quality(raw[6])!
	ts_src := u8_to_time_source(raw[7])!
	sensor_id := read_u64_le(raw, 8)
	if sensor_id == 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMP sensor_id must be non-zero')
	}
	channel_id := read_u32_le(raw, 16)
	rec_max := read_u32_le(raw, 20)
	if rec_max == 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMP spool_max_samples must be positive')
	}
	if rec_max != u32(expected_max_samples) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'TSMP spool_max_samples does not match SpoolConfig.max_samples')
	}
	seq := read_u64_le(raw, 24)
	ts_sec := i64(read_u64_le(raw, 32))
	ts_nsec := read_u32_le(raw, 40)
	if ts_nsec > u32(999_999_999) {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMP nanoseconds out of range')
	}
	ts_off_m := i16(read_u16_le(raw, 44))
	ts_off_k := u8_to_offset_kind(raw[46])!
	if ts_off_k != .fixed_offset && ts_off_m != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'non-zero TSMP offset_minutes for non-fixed offset')
	}
	if ts_off_m < -1439 || ts_off_m > 1439 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMP offset_minutes out of range')
	}
	ts_fdig := raw[47]
	if ts_fdig > 9 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMP frac_digits out of range')
	}
	ts := clock.new_timestamp(ts_sec, int(ts_nsec), int(ts_off_m), ts_off_k, ts_fdig,
		ts_src) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_spool, .corrupt, 'corrupt TSMP timestamp')
	}
	_ = window.timestamp_to_ns(ts) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMP timestamp overflows i64 ns')
	}
	val := math.f64_from_bits(read_u64_le(raw, 48))
	if !math.is_finite(val) {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'non-finite TSMP value')
	}
	u := decode_unit_fields(raw, 56)!
	if !unit_bits_equal(u, expected_unit) {
		return errors.new_literal(err_dimension_mismatch, .invalid_input, 'TSMP unit does not match canonical_unit')
	}
	q := units.new_quantity(val, u) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_spool, .corrupt, 'corrupt TSMP quantity')
	}
	return Sample{
		sensor_id:  sensor_id
		channel_id: channel_id
		seq:        seq
		ts:         ts
		quantity:   q
		quality:    qual
	}
}

struct SpoolMetaPayload {
	floor_seq       u64
	acked_seq       u64
	dropped_oldest  u64
	dropped_newest  u64
	acked_compacted u64
}

fn encode_tspm(meta SpoolMetaPayload, u units.Unit) []u8 {
	mut out := []u8{len: spool_meta_bytes, cap: spool_meta_bytes}
	out[0] = spool_meta_magic[0]
	out[1] = spool_meta_magic[1]
	out[2] = spool_meta_magic[2]
	out[3] = spool_meta_magic[3]
	write_u16_le(mut out, 4, spool_format_version)
	write_u16_le(mut out, 6, u16(0))
	write_u64_le(mut out, 8, meta.floor_seq)
	write_u64_le(mut out, 16, meta.acked_seq)
	write_u64_le(mut out, 24, meta.dropped_oldest)
	write_u64_le(mut out, 32, meta.dropped_newest)
	write_u64_le(mut out, 40, meta.acked_compacted)
	write_unit_fields(mut out, 48, u)
	return out
}

fn decode_tspm(raw []u8, expected_unit units.Unit) !SpoolMetaPayload {
	if raw.len != spool_meta_bytes {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSPM payload length')
	}
	if raw[0] != spool_meta_magic[0] || raw[1] != spool_meta_magic[1]
		|| raw[2] != spool_meta_magic[2] || raw[3] != spool_meta_magic[3] {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSPM magic')
	}
	if read_u16_le(raw, 4) != spool_format_version || read_u16_le(raw, 6) != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSPM version or reserved bytes')
	}
	floor_seq := read_u64_le(raw, 8)
	if floor_seq == 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSPM floor_seq must be >= 1')
	}
	u := decode_unit_fields(raw, 48)!
	if !unit_bits_equal(u, expected_unit) {
		return errors.new_literal(err_dimension_mismatch, .invalid_input, 'TSPM unit does not match canonical_unit')
	}
	return SpoolMetaPayload{
		floor_seq:       floor_seq
		acked_seq:       read_u64_le(raw, 16)
		dropped_oldest:  read_u64_le(raw, 24)
		dropped_newest:  read_u64_le(raw, 32)
		acked_compacted: read_u64_le(raw, 40)
	}
}

fn map_spool_journal_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		journal.err_invalid_config {
			errors.new_literal(err_invalid_config, .invalid_input, 'invalid spool journal configuration')
		}
		journal.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'spool uninitialized')
		}
		journal.err_closed {
			errors.new_literal(err_closed, .closed, 'spool is closed')
		}
		journal.err_limit_exceeded {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spool byte limit exceeded')
		}
		journal.err_out_of_bounds {
			errors.new_literal(err_cursor_invalidated, .conflict, 'spool cursor invalidated by compaction')
		}
		journal.err_corrupt_record {
			errors.new_literal(err_corrupt_spool, .corrupt, 'corrupt spool journal record')
		}
		journal.err_io_failed {
			errors.new_literal(err_io_failed, .unavailable, 'spool I/O failed')
		}
		journal.err_canceled {
			errors.new_literal(err_canceled, .canceled, 'spool operation canceled')
		}
		journal.err_deadline_exceeded {
			errors.new_literal(err_deadline_exceeded, .timeout, 'spool operation deadline exceeded')
		}
		journal.err_invalid_context {
			errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
		}
		journal.err_buffer_too_small, journal.err_snapshot_misaligned {
			errors.new_literal(err_invalid_input, .invalid_input, 'invalid spool buffer or snapshot alignment')
		}
		else {
			errors.new_literal(err_io_failed, .unavailable, 'spool journal error')
		}
	}
}

fn build_spool_journal_config(cfg SpoolConfig) journal.JournalConfig {
	return journal.JournalConfig{
		durability:       cfg.durability
		checksum:         .crc32c
		recovery:         cfg.recovery
		max_record_bytes: u64(spool_sample_bytes)
		max_total_bytes:  cfg.max_total_bytes
	}
}

// SpoolCursor replays unacknowledged, uncompacted samples from a TelemetrySpool
// across both legacy v1 TSMP single-sample records and v2 TSMB compressed blocks.
// Single owner; call destroy() idempotently under -gc none.
pub struct SpoolCursor {
mut:
	inner            journal.ReplayCursor
	open_instance_id u64
	compaction_gen   u64
	pending_block    SampleBlock
	pending_idx      int
	pending_seq      u64
	initialized      bool
}

fn next_spool_journal_record(ctx &bctx.Context, mut inner journal.ReplayCursor, mut j journal.Journal) !(journal.Record, bool) {
	return inner.next(ctx, mut j)
}

fn is_tsmb_payload(raw []u8) bool {
	return raw.len >= 4 && raw[0] == spool_block_magic[0] && raw[1] == spool_block_magic[1]
		&& raw[2] == spool_block_magic[2] && raw[3] == spool_block_magic[3]
}

fn decode_spool_record_into(raw []u8, rseq u64, canonical_unit units.Unit, max_samples int, max_block_samples int, mut out SpooledSample, mut pending_block SampleBlock) !int {
	if is_tsmb_payload(raw) {
		pending_block.destroy()
		pending_block = decode_tsmb_block(raw, canonical_unit, true, max_samples, max_block_samples)!
		first := pending_block.buf.at(0) or {
			pending_block.destroy()
			return map_mem_err(err)
		}
		is_last := pending_block.len() <= 1
		out = SpooledSample{
			journal_seq:     rseq
			sample:          first
			record_complete: is_last
		}
		if !is_last {
			return 2
		}
		pending_block.destroy()
		return 1
	}
	sample := decode_tsmp(raw, canonical_unit, max_samples)!
	out = SpooledSample{
		journal_seq:     rseq
		sample:          sample
		record_complete: true
	}
	return 1
}

fn validate_spool_record_payload(raw []u8, canonical_unit units.Unit, max_samples int, max_block_samples int) ! {
	if is_tsmb_payload(raw) {
		mut blk := decode_tsmb_block(raw, canonical_unit, true, max_samples, max_block_samples)!
		blk.destroy()
		return
	}
	_ = decode_tsmp(raw, canonical_unit, max_samples)!
}

fn (mut c SpoolCursor) step_once(ctx &bctx.Context, mut sp TelemetrySpool, mut out SpooledSample) !int {
	if c.pending_idx < c.pending_block.len() {
		if c.pending_seq < sp.floor_seq || c.pending_seq <= sp.acked_seq {
			c.pending_block.destroy()
			c.pending_idx = 0
			return 1
		}
		s := c.pending_block.buf.at(c.pending_idx) or { return map_mem_err(err) }
		c.pending_idx++
		is_last := c.pending_idx >= c.pending_block.len()
		if is_last {
			c.pending_block.destroy()
			c.pending_idx = 0
		}
		out = SpooledSample{
			journal_seq:     c.pending_seq
			sample:          s
			record_complete: is_last
		}
		return 2
	}
	mut rec, has_more := next_spool_journal_record(ctx, mut c.inner, mut sp.j) or {
		return map_spool_journal_err(err)
	}
	if !has_more {
		return 0
	}
	if rec.kind() == .snapshot_marker {
		rec.destroy()
		return 1
	}
	rseq := rec.seq()
	if rseq < sp.floor_seq || rseq <= sp.acked_seq {
		rec.destroy()
		return 1
	}
	mode := decode_spool_record_into(rec.payload_view(), rseq, sp.cfg.canonical_unit,
		sp.cfg.max_samples, sp.max_block_samples, mut out, mut c.pending_block) or {
		rec.destroy()
		return err
	}
	rec.destroy()
	if mode == 2 {
		c.pending_idx = 1
		c.pending_seq = rseq
	}
	return 2
}

// next reads and validates the next unacknowledged Sample from sp.
// Propagates err_cursor_invalidated (50216) if compacted and err_corrupt_spool (50211) on corruption.
pub fn (mut c SpoolCursor) next(ctx &bctx.Context, mut sp TelemetrySpool) !(SpooledSample, bool) {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'spool cursor uninitialized')
	}
	sp.check_ready()!
	if c.open_instance_id != sp.open_instance_id {
		return errors.new_literal(err_cursor_invalidated, .conflict, 'spool cursor does not belong to this spool instance')
	}
	if c.compaction_gen != sp.compaction_gen {
		c.pending_block.destroy()
		c.pending_idx = 0
		return errors.new_literal(err_cursor_invalidated, .conflict, 'spool cursor invalidated by compaction')
	}
	check_ctx_ready(ctx)!
	mut out := SpooledSample{}
	for {
		st := c.step_once(ctx, mut sp, mut out)!
		if st == 0 {
			return SpooledSample{}, false
		}
		if st == 2 {
			return out, true
		}
	}
	return SpooledSample{}, false
}

// destroy releases cursor resources idempotently under -gc none.
pub fn (mut c SpoolCursor) destroy() {
	if !c.initialized {
		return
	}
	c.initialized = false
	c.pending_block.destroy()
	c.pending_idx = 0
	c.inner.destroy()
}

// TelemetrySpool persists unit-normalized Samples in a bounded storage.journal
// with explicit LossPolicy, ack_up_to + compact_acked, and crash-safe .drop_oldest.
// Supports both legacy v1 TSMP single-sample records and v2 TSMB Gorilla blocks.
// Single owner; call close() / destroy() idempotently under -gc none.
pub struct TelemetrySpool {
	cfg SpoolConfig
mut:
	j                 journal.Journal
	open_instance_id  u64
	compaction_gen    u64
	retained_seqs     []u64
	retained_head     int
	retained_len      int
	offered           u64
	appended          u64
	filtered_qual     u64
	dropped_newest    u64
	dropped_oldest    u64
	rejected_full     u64
	floor_seq         u64
	acked_seq         u64
	acked_compacted   u64
	block_enabled     bool
	max_block_samples int
	max_block_bytes   u64
	gorilla_cfg       GorillaConfig
	fenced            bool
	closed            bool
	initialized       bool
}

fn (mut sp TelemetrySpool) push_retained_seq(seq u64) {
	cap_len := sp.retained_seqs.len
	idx := (sp.retained_head + sp.retained_len) % cap_len
	sp.retained_seqs[idx] = seq
	sp.retained_len++
}

fn (mut sp TelemetrySpool) pop_retained_seq() u64 {
	if sp.retained_len == 0 {
		return 0
	}
	seq := sp.retained_seqs[sp.retained_head]
	sp.retained_head = (sp.retained_head + 1) % sp.retained_seqs.len
	sp.retained_len--
	return seq
}

fn (sp &TelemetrySpool) peek_retained_seq(offset int) u64 {
	idx := (sp.retained_head + offset) % sp.retained_seqs.len
	return sp.retained_seqs[idx]
}

const spool_bg_ctx = bctx.background()

fn next_init_record(mut cur journal.ReplayCursor, mut j journal.Journal) !(journal.Record, bool) {
	return cur.next(&spool_bg_ctx, mut j)
}

fn init_spool_from_journal(mut j journal.Journal, cfg SpoolConfig) !TelemetrySpool {
	return init_spool_from_journal_with_blocks(mut j, cfg, 0, u64(spool_sample_bytes),
		GorillaConfig{})
}

fn init_spool_from_journal_with_blocks(mut j journal.Journal, cfg SpoolConfig, max_block_samples int, max_block_bytes u64, gorilla_cfg GorillaConfig) !TelemetrySpool {
	_ = telemetry_flow_version()
	instance_id := next_spool_instance_id()!
	mut floor_seq := u64(1)
	mut acked_seq := u64(0)
	mut dropped_oldest := u64(0)
	mut dropped_newest := u64(0)
	mut acked_compacted := u64(0)

	mut snap_ok := true
	mut snap := j.latest_snapshot() or {
		snap_ok = false
		code := errors.code_of(err)
		if code != journal.err_out_of_bounds {
			return map_spool_journal_err(err)
		}
		errors.destroy_error(err)
		journal.Snapshot{}
	}
	if snap_ok {
		snap_seq := snap.at_seq()
		meta := decode_tspm(snap.payload_view(), cfg.canonical_unit) or {
			snap.destroy()
			return err
		}
		snap.destroy()
		if meta.floor_seq - 1 > snap_seq || meta.acked_seq > snap_seq {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'TSPM sequence exceeds snapshot at_seq')
		}
		removed_sum := memory.checked_add_u64(meta.dropped_oldest, meta.acked_compacted) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_spool, .corrupt, 'TSPM removal counters overflow')
		}
		if meta.floor_seq - 1 != removed_sum {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'TSPM floor_seq inconsistent with dropped_oldest and acked_compacted')
		}
		floor_seq = meta.floor_seq
		acked_seq = meta.acked_seq
		dropped_oldest = meta.dropped_oldest
		dropped_newest = meta.dropped_newest
		acked_compacted = meta.acked_compacted
	}

	mut replayed := []u64{cap: cfg.max_samples + 2}
	mut replayed_freed := false
	defer {
		if !replayed_freed && replayed.cap > 0 {
			unsafe { replayed.free() }
		}
	}

	mut has_marker := false
	mut cur := j.replay_from(1) or { return map_spool_journal_err(err) }
	for {
		mut rec, has_more := next_init_record(mut cur, mut j) or {
			cur.destroy()
			return map_spool_journal_err(err)
		}
		if !has_more {
			break
		}
		if rec.kind() == .snapshot_marker {
			has_marker = true
			rec.destroy()
			continue
		}
		rseq := rec.seq()
		validate_spool_record_payload(rec.payload_view(), cfg.canonical_unit, cfg.max_samples,
			max_block_samples) or {
			rec.destroy()
			cur.destroy()
			return err
		}
		rec.destroy()
		if rseq < floor_seq {
			continue
		}
		if replayed.len >= replayed.cap {
			new_cap := if replayed.cap == 0 { 16 } else { replayed.cap * 2 }
			mut next := []u64{cap: new_cap}
			for v in replayed {
				next << v
			}
			unsafe {
				replayed.free()
				replayed = next
			}
		}
		replayed << rseq
	}
	cur.destroy()

	// Finish any interrupted compaction / trailing marker rewrite (including seq == 0 markers
	// skipped by replay_from(1)) before eviction repair, reusing persisted snapshot (0 extra bytes).
	if snap_ok && (has_marker || (j.first_seq() > 0 && j.first_seq() < floor_seq)
		|| j.recovery_report().valid_records > u64(replayed.len)) {
		_ = j.compact_before(floor_seq) or { return map_spool_journal_err(err) }
	}

	mut start_idx := 0
	if cfg.loss_policy == .drop_oldest {
		if replayed.len > cfg.max_samples + 1 {
			return errors.new_literal(err_invalid_config, .invalid_input, 'reopened spool retained count exceeds max_samples')
		}
		if replayed.len == cfg.max_samples + 1 {
			floor_seq = replayed[1]
			dropped_oldest++
			start_idx = 1
			tspm := encode_tspm(SpoolMetaPayload{
				floor_seq:       floor_seq
				acked_seq:       acked_seq
				dropped_oldest:  dropped_oldest
				dropped_newest:  dropped_newest
				acked_compacted: acked_compacted
			}, cfg.canonical_unit)
			defer {
				unsafe { tspm.free() }
			}
			mut new_snap := j.snapshot(tspm) or { return map_spool_journal_err(err) }
			new_snap.destroy()
			_ = j.compact_before(floor_seq) or { return map_spool_journal_err(err) }
		}
	} else if replayed.len > cfg.max_samples {
		return errors.new_literal(err_invalid_config, .invalid_input, 'reopened spool retained count exceeds max_samples')
	}

	ring_cap := cfg.max_samples + 2
	mut seqs := []u64{len: ring_cap, cap: ring_cap}
	mut ok := false
	defer {
		if !ok {
			unsafe { seqs.free() }
		}
	}
	count := replayed.len - start_idx
	for i := 0; i < count; i++ {
		seqs[i] = replayed[start_idx + i]
	}
	if replayed.cap > 0 {
		unsafe { replayed.free() }
	}
	replayed_freed = true

	ok = true
	return TelemetrySpool{
		cfg:               cfg
		j:                 j
		open_instance_id:  instance_id
		retained_seqs:     seqs
		retained_head:     0
		retained_len:      count
		dropped_newest:    dropped_newest
		dropped_oldest:    dropped_oldest
		floor_seq:         floor_seq
		acked_seq:         acked_seq
		acked_compacted:   acked_compacted
		block_enabled:     max_block_samples > 0
		max_block_samples: max_block_samples
		max_block_bytes:   max_block_bytes
		gorilla_cfg:       gorilla_cfg
		initialized:       true
	}
}

// open_spool_memory creates an in-memory TelemetrySpool.
pub fn open_spool_memory(cfg SpoolConfig) !TelemetrySpool {
	cfg.validate()!
	jcfg := build_spool_journal_config(cfg)
	mut j := journal.open_memory(jcfg) or { return map_spool_journal_err(err) }
	mut sp := init_spool_from_journal(mut j, cfg) or {
		j.destroy()
		return err
	}
	return sp
}

// open_spool_file opens or creates a file-backed TelemetrySpool at path.
pub fn open_spool_file(path string, cfg SpoolConfig) !TelemetrySpool {
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spool file path must not be empty')
	}
	cfg.validate()!
	jcfg := build_spool_journal_config(cfg)
	mut j := journal.open_file(path, jcfg) or { return map_spool_journal_err(err) }
	mut sp := init_spool_from_journal(mut j, cfg) or {
		j.destroy()
		return err
	}
	return sp
}

// open_spool_memory_from_bytes opens an in-memory TelemetrySpool from raw journal bytes.
pub fn open_spool_memory_from_bytes(raw []u8, cfg SpoolConfig) !TelemetrySpool {
	cfg.validate()!
	jcfg := build_spool_journal_config(cfg)
	mut j := journal.open_memory_from_bytes(raw, jcfg) or { return map_spool_journal_err(err) }
	mut sp := init_spool_from_journal(mut j, cfg) or {
		j.destroy()
		return err
	}
	return sp
}

fn (sp &TelemetrySpool) check_ready() ! {
	if !sp.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'spool uninitialized')
	}
	if sp.closed {
		return errors.new_literal(err_closed, .closed, 'spool is closed')
	}
	if sp.fenced {
		return errors.new_literal(err_io_failed, .unavailable, 'spool is fenced after I/O failure')
	}
}

fn (mut sp TelemetrySpool) map_and_fence_err(err IError) IError {
	if errors.code_of(err) == journal.err_io_failed {
		sp.fenced = true
	}
	return map_spool_journal_err(err)
}

// append validates s, converts it into canonical_unit, enforces quality_policy and loss_policy,
// and appends an 80-byte TSMP record. Under .drop_oldest, appends before committing TSPM and compacting.
pub fn (mut sp TelemetrySpool) append(s Sample) !SpoolMeta {
	sp.check_ready()!
	norm := s.convert(sp.cfg.canonical_unit)!
	if !quality_admitted(sp.cfg.quality_policy, norm.quality) {
		sp.offered++
		sp.filtered_qual++
		return SpoolMeta{
			status: .filtered_quality
		}
	}
	if sp.retained_len >= sp.cfg.max_samples {
		match sp.cfg.loss_policy {
			.fail_fast {
				sp.offered++
				sp.rejected_full++
				return errors.new_literal(err_full, .limit_exceeded, 'telemetry spool is full')
			}
			.drop_newest {
				sp.offered++
				sp.dropped_newest++
				return SpoolMeta{
					status: .dropped_newest
				}
			}
			.drop_oldest {
				tsmp := encode_tsmp(norm, sp.cfg.max_samples)
				defer {
					unsafe { tsmp.free() }
				}
				// Step 1: append new sample first so existing samples are untouched if append fails.
				meta := sp.j.append(tsmp) or { return sp.map_and_fence_err(err) }
				// Step 2: compute new floor_seq and persist atomic TSPM commit point before mutating logical stats.
				new_floor := if sp.retained_len >= 2 { sp.peek_retained_seq(1) } else { meta.seq }
				new_dropped_oldest := sp.dropped_oldest + 1
				tspm := encode_tspm(SpoolMetaPayload{
					floor_seq:       new_floor
					acked_seq:       sp.acked_seq
					dropped_oldest:  new_dropped_oldest
					dropped_newest:  sp.dropped_newest
					acked_compacted: sp.acked_compacted
				}, sp.cfg.canonical_unit)
				defer {
					unsafe { tspm.free() }
				}
				mut snap := sp.j.snapshot(tspm) or {
					sp.fenced = true
					return map_spool_journal_err(err)
				}
				snap.destroy()
				sp.offered++
				sp.appended++
				sp.push_retained_seq(meta.seq)
				_ = sp.pop_retained_seq()
				sp.floor_seq = new_floor
				sp.dropped_oldest = new_dropped_oldest
				// Step 3: compact evicted oldest record(s).
				_ = sp.j.compact_before(new_floor) or {
					sp.fenced = true
					return map_spool_journal_err(err)
				}
				sp.compaction_gen++
				return SpoolMeta{
					status:      .dropped_oldest
					journal_seq: meta.seq
					synced:      meta.synced
				}
			}
			.unset {
				return errors.new_literal(err_invalid_config, .invalid_input, 'unset loss policy')
			}
		}
	}
	tsmp := encode_tsmp(norm, sp.cfg.max_samples)
	defer {
		unsafe { tsmp.free() }
	}
	meta := sp.j.append(tsmp) or { return sp.map_and_fence_err(err) }
	sp.offered++
	sp.push_retained_seq(meta.seq)
	sp.appended++
	return SpoolMeta{
		status:      .appended
		journal_seq: meta.seq
		synced:      meta.synced
	}
}

// sync flushes pending buffered writes to durable storage.
pub fn (mut sp TelemetrySpool) sync() ! {
	sp.check_ready()!
	sp.j.sync() or {
		sp.fenced = true
		return map_spool_journal_err(err)
	}
}

// ack_up_to advances the cumulative acknowledged journal sequence number.
pub fn (mut sp TelemetrySpool) ack_up_to(journal_seq u64) ! {
	sp.check_ready()!
	if journal_seq == 0 || journal_seq > sp.j.last_seq() || journal_seq < sp.acked_seq {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid or regressive ack_up_to sequence')
	}
	sp.acked_seq = journal_seq
}

// compact_acked persists TSPM metadata and physically reclaims acknowledged records.
pub fn (mut sp TelemetrySpool) compact_acked() !u64 {
	sp.check_ready()!
	next_s := if sp.j.next_seq() == 0 { u64(1) } else { sp.j.next_seq() }
	mut new_floor := sp.floor_seq
	if sp.acked_seq + 1 > new_floor {
		new_floor = sp.acked_seq + 1
	}
	if new_floor > next_s {
		new_floor = next_s
	}
	mut reclaimed := u64(0)
	for i := 0; i < sp.retained_len; i++ {
		if sp.peek_retained_seq(i) < new_floor {
			reclaimed++
		} else {
			break
		}
	}
	new_acked_compacted := sp.acked_compacted + reclaimed
	tspm := encode_tspm(SpoolMetaPayload{
		floor_seq:       new_floor
		acked_seq:       sp.acked_seq
		dropped_oldest:  sp.dropped_oldest
		dropped_newest:  sp.dropped_newest
		acked_compacted: new_acked_compacted
	}, sp.cfg.canonical_unit)
	defer {
		unsafe { tspm.free() }
	}
	old_size := sp.j.size_bytes()
	mut snap := sp.j.snapshot(tspm) or {
		sp.fenced = true
		return map_spool_journal_err(err)
	}
	snap.destroy()
	for _ in 0 .. int(reclaimed) {
		_ = sp.pop_retained_seq()
	}
	sp.floor_seq = new_floor
	sp.acked_compacted = new_acked_compacted
	_ = sp.j.compact_before(new_floor) or {
		sp.fenced = true
		return map_spool_journal_err(err)
	}
	sp.compaction_gen++
	new_size := sp.j.size_bytes()
	return if old_size > new_size { old_size - new_size } else { u64(0) }
}

// replay_unacked opens a SpoolCursor starting at the first unacknowledged, uncompacted record.
pub fn (mut sp TelemetrySpool) replay_unacked() !SpoolCursor {
	sp.check_ready()!
	mut start_seq := sp.floor_seq
	if sp.acked_seq + 1 > start_seq {
		start_seq = sp.acked_seq + 1
	}
	if start_seq == 0 {
		start_seq = 1
	}
	cur := sp.j.replay_from(start_seq) or { return map_spool_journal_err(err) }
	return SpoolCursor{
		inner:            cur
		open_instance_id: sp.open_instance_id
		compaction_gen:   sp.compaction_gen
		initialized:      true
	}
}

// copy_raw_bytes_into copies the raw backing journal bytes into caller-supplied dst.
pub fn (sp &TelemetrySpool) copy_raw_bytes_into(mut dst []u8) !int {
	sp.check_ready()!
	return sp.j.copy_raw_bytes_into(mut dst) or { return map_spool_journal_err(err) }
}

struct ExportWriterGuard {
	inner byteio.WriterRef
mut:
	failed bool
}

fn guarded_export_write(user_data voidptr, src []u8) !int {
	mut guard := unsafe { &ExportWriterGuard(user_data) }
	return guard.inner.write(src) or {
		guard.failed = true
		return err
	}
}

// export_to streams the raw backing journal bytes to a tasks.byteio writer.
// Writer errors are returned unchanged.
pub fn (mut sp TelemetrySpool) export_to(ctx &bctx.Context, writer byteio.WriterRef) !u64 {
	sp.check_ready()!
	check_ctx_ready(ctx)!
	mut guard := ExportWriterGuard{
		inner: writer
	}
	// Borrow the guard via a mutable parameter to keep it on the stack in V.
	written := sp.export_with_guard(ctx, mut guard)!
	return written
}

fn (mut sp TelemetrySpool) export_with_guard(ctx &bctx.Context, mut guard ExportWriterGuard) !u64 {
	// Journal export invokes its writer synchronously and never retains user_data.
	guarded_writer := byteio.new_writer_ref(guarded_export_write, voidptr(&guard))!
	return sp.j.export_to(ctx, guarded_writer) or {
		if guard.failed {
			return err
		}
		return map_spool_journal_err(err)
	}
}

// size_bytes returns the current physical byte size of the backing journal.
pub fn (sp &TelemetrySpool) size_bytes() u64 {
	if !sp.initialized || sp.closed {
		return 0
	}
	return sp.j.size_bytes()
}

// stats returns current spool accounting counters.
pub fn (sp &TelemetrySpool) stats() SpoolStats {
	if !sp.initialized {
		return SpoolStats{}
	}
	return SpoolStats{
		offered:          sp.offered
		appended:         sp.appended
		retained:         u64(sp.retained_len)
		filtered_quality: sp.filtered_qual
		dropped_newest:   sp.dropped_newest
		dropped_oldest:   sp.dropped_oldest
		rejected_full:    sp.rejected_full
		floor_seq:        sp.floor_seq
		acked_seq:        sp.acked_seq
		acked_compacted:  sp.acked_compacted
	}
}

// recovery_report returns the underlying storage.journal RecoveryReport.
pub fn (sp &TelemetrySpool) recovery_report() journal.RecoveryReport {
	if !sp.initialized {
		return journal.RecoveryReport{}
	}
	return sp.j.recovery_report()
}

// close closes the underlying journal cleanly, propagating any OS close error.
pub fn (mut sp TelemetrySpool) close() ! {
	if !sp.initialized || sp.closed {
		return
	}
	sp.closed = true
	sp.j.close() or { return map_spool_journal_err(err) }
}

// destroy closes and releases all owned resources idempotently under -gc none.
pub fn (mut sp TelemetrySpool) destroy() {
	if !sp.initialized {
		return
	}
	sp.initialized = false
	sp.closed = true
	sp.j.destroy()
	if sp.retained_seqs.cap > 0 {
		unsafe { sp.retained_seqs.free() }
	}
	sp.retained_seqs = []u64{}
	sp.retained_head = 0
	sp.retained_len = 0
}
