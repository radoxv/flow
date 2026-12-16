module telemetry

import base.clock
import base.errors
import flow.window
import kernels.units
import math
import memory
import storage.journal
import storage.pages

// On-disk binary format constants for TSMB v2 compressed sample block records.
pub const spool_block_magic = [u8(`T`), `S`, `M`, `B`]!
pub const spool_block_format_version = u16(2)
pub const spool_block_header_bytes = 48

const tsmb_flag_uniform_meta = u8(1)
const tsmb_flag_unit_stride_seq = u8(2)
const tsmb_meta_entry_bytes = 17

// SampleBlock owns a decoded sequence of validated finite Samples in a memory.Buffer[Sample].
// Single owner; call destroy() idempotently under -gc none.
pub struct SampleBlock {
mut:
	buf         memory.Buffer[Sample]
	count_val   int
	initialized bool
}

// len returns the number of decoded samples (0 if uninitialized).
pub fn (b &SampleBlock) len() int {
	return if b.initialized { b.count_val } else { 0 }
}

// at returns the decoded Sample at index.
pub fn (b &SampleBlock) at(index int) !Sample {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sample block uninitialized')
	}
	if index < 0 || index >= b.count_val {
		return errors.new_literal(err_invalid_input, .invalid_input, 'sample block index out of bounds')
	}
	return b.buf.at(index) or { return map_mem_err(err) }
}

// destroy releases the owned buffer idempotently under -gc none.
pub fn (mut b SampleBlock) destroy() {
	if !b.initialized {
		return
	}
	b.initialized = false
	b.count_val = 0
	b.buf.destroy()
}

fn tsmb_compute_crc32c(raw []u8) u32 {
	mut state := pages.crc32c_init()
	hdr_part := unsafe { raw[0..44] }
	state = pages.crc32c_update(state, hdr_part)
	body_part := unsafe { raw[48..raw.len] }
	state = pages.crc32c_update(state, body_part)
	return pages.crc32c_finalize(state)
}

fn write_sample_meta(mut dst []u8, off int, s Sample) {
	write_u64_le(mut dst, off, s.sensor_id)
	write_u32_le(mut dst, off + 8, s.channel_id)
	dst[off + 12] = time_source_to_u8(s.ts.source())
	write_u16_le(mut dst, off + 13, u16(i16(s.ts.offset_minutes())))
	dst[off + 15] = offset_kind_to_u8(s.ts.offset_kind())
	dst[off + 16] = s.ts.frac_digits()
}

struct DecodedSampleMeta {
	sensor_id  u64
	channel_id u32
	ts_source  clock.TimeSource
	ts_off_m   i16
	ts_off_k   clock.OffsetKind
	ts_fdig    u8
}

fn decode_sample_meta(raw []u8, off int) !DecodedSampleMeta {
	sensor_id := read_u64_le(raw, off)
	if sensor_id == 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB sensor_id must be non-zero')
	}
	channel_id := read_u32_le(raw, off + 8)
	ts_src := u8_to_time_source(raw[off + 12])!
	ts_off_m := i16(read_u16_le(raw, off + 13))
	ts_off_k := u8_to_offset_kind(raw[off + 15])!
	if ts_off_k != .fixed_offset && ts_off_m != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'non-zero TSMB offset_minutes for non-fixed offset')
	}
	if ts_off_m < -1439 || ts_off_m > 1439 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB offset_minutes out of range')
	}
	ts_fdig := raw[off + 16]
	if ts_fdig > 9 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB frac_digits out of range')
	}
	return DecodedSampleMeta{
		sensor_id:  sensor_id
		channel_id: channel_id
		ts_source:  ts_src
		ts_off_m:   ts_off_m
		ts_off_k:   ts_off_k
		ts_fdig:    ts_fdig
	}
}

fn reconstruct_timestamp_with_meta(ts_ns i64, m DecodedSampleMeta) !clock.Timestamp {
	mut sec := ts_ns / i64(1_000_000_000)
	mut rem := ts_ns % i64(1_000_000_000)
	if rem < 0 {
		rem += i64(1_000_000_000)
		sec -= 1
	}
	ts := clock.new_timestamp(sec, int(rem), int(m.ts_off_m), m.ts_off_k, m.ts_fdig,
		m.ts_source) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_spool, .corrupt, 'corrupt TSMB timestamp')
	}
	_ = window.timestamp_to_ns(ts) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB timestamp overflows i64 ns')
	}
	return ts
}

// EncodedSampleBlock owns an encoded TSMB v2 compressed sample block together
// with the verified GorillaBlockHeader of its embedded TSGB v2 payload.
// Single owner; call destroy() idempotently under -gc none.
pub struct EncodedSampleBlock {
	g_hdr      GorillaBlockHeader
	crc_val    u32
	sample_cnt int
mut:
	buf         memory.Buffer[u8]
	byte_len    int
	initialized bool
}

// sample_count returns the number of samples encoded in b (0 if uninitialized).
pub fn (b &EncodedSampleBlock) sample_count() int {
	return if b.initialized { b.sample_cnt } else { 0 }
}

// len returns the total encoded TSMB byte length of b (0 if uninitialized).
pub fn (b &EncodedSampleBlock) len() int {
	return if b.initialized { b.byte_len } else { 0 }
}

// crc32c returns the TSMB v2 CRC32C checksum (0 if uninitialized).
pub fn (b &EncodedSampleBlock) crc32c() u32 {
	return if b.initialized { b.crc_val } else { 0 }
}

// gorilla_header returns the actual GorillaBlockHeader of the embedded TSGB v2 payload.
pub fn (b &EncodedSampleBlock) gorilla_header() GorillaBlockHeader {
	return if b.initialized { b.g_hdr } else { GorillaBlockHeader{} }
}

// bytes_view returns a non-owning view of b's encoded TSMB v2 bytes.
pub fn (b &EncodedSampleBlock) bytes_view() !memory.View[u8] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'encoded sample block uninitialized')
	}
	return b.buf.view(0, b.byte_len) or { return map_mem_err(err) }
}

// copy_into copies b's encoded TSMB v2 bytes into caller-supplied dst.
pub fn (b &EncodedSampleBlock) copy_into(mut dst []u8) !int {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'encoded sample block uninitialized')
	}
	if dst.len < b.byte_len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'destination slice too small for encoded sample block')
	}
	v := b.buf.view(0, b.byte_len) or { return map_mem_err(err) }
	for i := 0; i < b.byte_len; i++ {
		dst[i] = v.at(i) or { return map_mem_err(err) }
	}
	return b.byte_len
}

// destroy releases b's owned buffer idempotently under -gc none.
pub fn (mut b EncodedSampleBlock) destroy() {
	if !b.initialized {
		return
	}
	b.initialized = false
	b.byte_len = 0
	b.buf.destroy()
}

struct TsmbEncodeOutput {
	bytes []u8
	g_hdr GorillaBlockHeader
	crc   u32
}

fn encode_tsmb_payload(samples []Sample, canonical_unit units.Unit, spool_max_records u32, cfg GorillaConfig) !TsmbEncodeOutput {
	cfg.validate()!
	if !canonical_unit.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid canonical_unit for TSMB block')
	}
	n := samples.len
	if n <= 0 || n > max_gorilla_block_samples {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid sample count for TSMB block')
	}

	mut norm := []Sample{len: n, cap: n}
	mut ts_arr := []i64{len: n, cap: n}
	mut val_arr := []f64{len: n, cap: n}
	defer {
		unsafe {
			norm.free()
			ts_arr.free()
			val_arr.free()
		}
	}

	for i := 0; i < n; i++ {
		s := samples[i].convert(canonical_unit)!
		ts_ns := s.timestamp_ns()!
		norm[i] = s
		ts_arr[i] = ts_ns
		val_arr[i] = s.quantity.value()
	}

	mut uniform_meta := true
	mut unit_stride_seq := true
	s0 := norm[0]
	for i := 1; i < n; i++ {
		si := norm[i]
		if si.sensor_id != s0.sensor_id || si.channel_id != s0.channel_id
			|| si.ts.source() != s0.ts.source() || si.ts.offset_minutes() != s0.ts.offset_minutes()
			|| si.ts.offset_kind() != s0.ts.offset_kind()
			|| si.ts.frac_digits() != s0.ts.frac_digits() {
			uniform_meta = false
		}
		if s0.seq > max_u64 - u64(i) || si.seq != s0.seq + u64(i) {
			unit_stride_seq = false
		}
	}

	max_g := gorilla_max_encoded_bytes(n, cfg)!
	mut g_scratch := []u8{len: max_g, cap: max_g}
	defer {
		unsafe { g_scratch.free() }
	}
	g_res := encode_gorilla_block_into(ts_arr, val_arr, cfg, mut g_scratch)!

	meta_bytes := if uniform_meta { tsmb_meta_entry_bytes } else { n * tsmb_meta_entry_bytes }
	seq_bytes := if unit_stride_seq { 8 } else { n * 8 }
	qual_bytes := (n + 3) / 4
	total_len := spool_block_header_bytes + meta_bytes + seq_bytes + qual_bytes +
		g_res.bytes_written

	mut out := []u8{len: total_len, cap: total_len}
	out[0] = spool_block_magic[0]
	out[1] = spool_block_magic[1]
	out[2] = spool_block_magic[2]
	out[3] = spool_block_magic[3]
	write_u16_le(mut out, 4, spool_block_format_version)
	mut flags := u8(0)
	if uniform_meta {
		flags |= tsmb_flag_uniform_meta
	}
	if unit_stride_seq {
		flags |= tsmb_flag_unit_stride_seq
	}
	out[6] = flags
	out[7] = 0
	write_u32_le(mut out, 8, u32(n))
	write_u32_le(mut out, 12, spool_max_records)
	write_unit_fields(mut out, 16, canonical_unit)
	write_u32_le(mut out, 40, u32(g_res.bytes_written))
	write_u32_le(mut out, 44, u32(0))

	mut off := spool_block_header_bytes
	if uniform_meta {
		write_sample_meta(mut out, off, s0)
		off += tsmb_meta_entry_bytes
	} else {
		for i := 0; i < n; i++ {
			write_sample_meta(mut out, off, norm[i])
			off += tsmb_meta_entry_bytes
		}
	}
	if unit_stride_seq {
		write_u64_le(mut out, off, s0.seq)
		off += 8
	} else {
		for i := 0; i < n; i++ {
			write_u64_le(mut out, off, norm[i].seq)
			off += 8
		}
	}
	for i := 0; i < n; i++ {
		q_bits := quality_to_u8(norm[i].quality) & u8(0x03)
		out[off + (i / 4)] |= q_bits << u8((i % 4) * 2)
	}
	off += qual_bytes
	for i := 0; i < g_res.bytes_written; i++ {
		out[off + i] = g_scratch[i]
	}

	crc := tsmb_compute_crc32c(out)
	write_u32_le(mut out, 44, crc)
	return TsmbEncodeOutput{
		bytes: out
		g_hdr: g_res.header
		crc:   crc
	}
}

fn decode_tsmb_block(raw []u8, expected_unit units.Unit, check_max_records bool, expected_max_records int, max_block_samples int) !SampleBlock {
	if raw.len < spool_block_header_bytes {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB block shorter than header')
	}
	if raw[0] != spool_block_magic[0] || raw[1] != spool_block_magic[1]
		|| raw[2] != spool_block_magic[2] || raw[3] != spool_block_magic[3] {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMB magic')
	}
	if read_u16_le(raw, 4) != spool_block_format_version {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'unsupported TSMB version')
	}
	flags := raw[6]
	if (flags & ~(tsmb_flag_uniform_meta | tsmb_flag_unit_stride_seq)) != 0 || raw[7] != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMB flags or reserved byte')
	}
	stored_crc := read_u32_le(raw, 44)
	if stored_crc != tsmb_compute_crc32c(raw) {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB CRC32C mismatch')
	}
	n_u32 := read_u32_le(raw, 8)
	if n_u32 == 0 || n_u32 > u32(max_gorilla_block_samples) {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMB sample_count')
	}
	n := int(n_u32)
	if max_block_samples > 0 && n > max_block_samples {
		return errors.new_literal(err_invalid_config, .invalid_input, 'TSMB sample_count exceeds configured max_block_samples')
	}
	rec_max := read_u32_le(raw, 12)
	if check_max_records {
		if rec_max == 0 {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB spool_max_records must be positive')
		}
		if rec_max != u32(expected_max_records) {
			return errors.new_literal(err_invalid_config, .invalid_input, 'TSMB spool_max_records does not match spool config')
		}
	}
	u := decode_unit_fields(raw, 16)!
	if !unit_bits_equal(u, expected_unit) {
		return errors.new_literal(err_dimension_mismatch, .invalid_input, 'TSMB unit does not match canonical_unit')
	}
	g_len_u64 := u64(read_u32_le(raw, 40))
	uniform_meta := (flags & tsmb_flag_uniform_meta) != 0
	unit_stride_seq := (flags & tsmb_flag_unit_stride_seq) != 0

	meta_bytes := if uniform_meta { tsmb_meta_entry_bytes } else { n * tsmb_meta_entry_bytes }
	seq_bytes := if unit_stride_seq { 8 } else { n * 8 }
	qual_bytes := (n + 3) / 4
	expected_total := u64(spool_block_header_bytes) + u64(meta_bytes) + u64(seq_bytes) +
		u64(qual_bytes) + g_len_u64
	if expected_total != u64(raw.len) || g_len_u64 < u64(gorilla_header_bytes) {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB payload length mismatch')
	}

	meta_off := spool_block_header_bytes
	seq_off := meta_off + meta_bytes
	qual_off := seq_off + seq_bytes
	g_off := qual_off + qual_bytes

	// Validate unused trailing quality bits in the final quality byte are zero.
	rem_q := n % 4
	if rem_q != 0 {
		last_q_byte := raw[qual_off + qual_bytes - 1]
		mask := u8(0xff) << u8(rem_q * 2)
		if (last_q_byte & mask) != 0 {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB non-zero trailing quality padding bits')
		}
	}

	mut uni_meta := DecodedSampleMeta{}
	if uniform_meta {
		uni_meta = decode_sample_meta(raw, meta_off)!
	}
	mut base_seq := u64(0)
	if unit_stride_seq {
		base_seq = read_u64_le(raw, seq_off)
		if n > 1 && base_seq > max_u64 - u64(n - 1) {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB unit-stride sequence overflow')
		}
	}

	g_slice := unsafe { raw[g_off..raw.len] }
	g_inspected := inspect_gorilla_block(g_slice)!
	if g_inspected.count != n {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB gorilla sample count mismatch')
	}
	mut out_ts := []i64{len: n, cap: n}
	mut out_vals := []f64{len: n, cap: n}
	defer {
		unsafe {
			out_ts.free()
			out_vals.free()
		}
	}
	g_hdr := decode_gorilla_block_into(g_slice, mut out_ts, mut out_vals)!
	if g_hdr.count != n {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMB gorilla sample count mismatch')
	}

	mut buf := memory.buffer[Sample](n) or { return map_mem_err(err) }
	mut ok := false
	defer {
		if !ok {
			buf.destroy()
		}
	}
	for i := 0; i < n; i++ {
		// Enforce TelemetrySpool finite-value contract (strictly rejecting NaN/Inf).
		if !math.is_finite(out_vals[i]) {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'non-finite TSMB value')
		}
		q_code := (raw[qual_off + (i / 4)] >> u8((i % 4) * 2)) & u8(0x03)
		qual := u8_to_quality(q_code)!
		m := if uniform_meta {
			uni_meta
		} else {
			decode_sample_meta(raw, meta_off + i * tsmb_meta_entry_bytes)!
		}
		seq := if unit_stride_seq { base_seq + u64(i) } else { read_u64_le(raw, seq_off + i * 8) }
		ts := reconstruct_timestamp_with_meta(out_ts[i], m)!
		q := units.new_quantity(out_vals[i], u) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_spool, .corrupt, 'corrupt TSMB quantity')
		}
		buf.set(i, Sample{
			sensor_id:  m.sensor_id
			channel_id: m.channel_id
			seq:        seq
			ts:         ts
			quantity:   q
			quality:    qual
		}) or { return map_mem_err(err) }
	}
	ok = true
	return SampleBlock{
		buf:         buf
		count_val:   n
		initialized: true
	}
}

// encode_sample_block_v2 encodes 1..N validated finite Samples (normalized into
// canonical_unit) into a self-contained, CRC32C-verified TSMB v2 compressed block
// with embedded TSGB v2 Gorilla payload and lossless civil timestamp metadata.
pub fn encode_sample_block_v2(samples []Sample, canonical_unit units.Unit, cfg GorillaConfig) !EncodedSampleBlock {
	res := encode_tsmb_payload(samples, canonical_unit, 0, cfg)!
	defer {
		unsafe { res.bytes.free() }
	}
	mut buf := memory.buffer[u8](res.bytes.len) or { return map_mem_err(err) }
	mut ok := false
	defer {
		if !ok {
			buf.destroy()
		}
	}
	for i := 0; i < res.bytes.len; i++ {
		buf.set(i, res.bytes[i]) or { return map_mem_err(err) }
	}
	ok = true
	return EncodedSampleBlock{
		g_hdr:       res.g_hdr
		crc_val:     res.crc
		sample_cnt:  samples.len
		buf:         buf
		byte_len:    res.bytes.len
		initialized: true
	}
}

// decode_sample_block decodes either a legacy v1 TSMP single-sample record (80B)
// or a v2 TSMB compressed sample block, preserving 100% backward-compatible v1
// decoding and enforcing finite-value and canonical_unit validation on both versions.
pub fn decode_sample_block(raw []u8, expected_unit units.Unit) !SampleBlock {
	if !expected_unit.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid expected_unit')
	}
	if raw.len < 4 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'sample block shorter than magic')
	}
	if raw[0] == spool_sample_magic[0] && raw[1] == spool_sample_magic[1]
		&& raw[2] == spool_sample_magic[2] && raw[3] == spool_sample_magic[3] {
		if raw.len != spool_sample_bytes {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid TSMP payload length')
		}
		rec_max := int(read_u32_le(raw, 20))
		if rec_max <= 0 {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'TSMP spool_max_samples must be positive')
		}
		s := decode_tsmp(raw, expected_unit, rec_max)!
		mut buf := memory.buffer[Sample](1) or { return map_mem_err(err) }
		buf.set(0, s) or {
			buf.destroy()
			return map_mem_err(err)
		}
		return SampleBlock{
			buf:         buf
			count_val:   1
			initialized: true
		}
	}
	if raw[0] == spool_block_magic[0] && raw[1] == spool_block_magic[1]
		&& raw[2] == spool_block_magic[2] && raw[3] == spool_block_magic[3] {
		return decode_tsmb_block(raw, expected_unit, false, 0, 0)
	}
	return errors.new_literal(err_corrupt_spool, .corrupt, 'unknown sample block magic')
}

fn min_one_sample_tsmb_bytes(policy GorillaFallbackPolicy) u64 {
	// 48B header + 17B uniform meta + 8B seq + 1B qual = 74B, plus 44B TSGB header + payload:
	// raw (16B) -> 134B; force_gorilla (16B restart entry + 8B val_0 = 24B) -> 142B.
	return if policy == .force_gorilla { u64(142) } else { u64(134) }
}

// min_block_spool_bytes returns the minimum max_total_bytes required for a v2
// block-enabled TelemetrySpool holding up to max_records records of up to
// max_block_bytes bytes each (with append-before-compact .drop_oldest headroom).
pub fn min_block_spool_bytes(max_records int, max_block_bytes u64) !u64 {
	if max_records <= 0 || u64(max_records) > u64(max_u32) || max_block_bytes < u64(134) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid block spool bounds')
	}
	framed_rec := memory.checked_add_u64(max_block_bytes, u64(36)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'block spool size overflow')
	}
	rec_slots := memory.checked_add_u64(u64(max_records), u64(2)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'block spool size overflow')
	}
	body := memory.checked_mul_u64(framed_rec, rec_slots) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'block spool size overflow')
	}
	total := memory.checked_add_u64(u64(408), body) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'block spool size overflow')
	}
	return total
}

// SpoolBlockConfig configures a v2 block-enabled TelemetrySpool that accepts both
// compressed TSMB v2 blocks (append_block) and legacy TSMP v1 records (append),
// and seamlessly replays mixed v1 + v2 journals.
pub struct SpoolBlockConfig {
pub:
	max_records       int
	max_block_samples int
	max_block_bytes   u64
	max_total_bytes   u64
	canonical_unit    units.Unit
	quality_policy    QualityPolicy
	loss_policy       LossPolicy
	durability        pages.DurabilityMode
	recovery          journal.RecoveryMode
	gorilla           GorillaConfig
}

// validate verifies all SpoolBlockConfig fields and headroom invariants.
pub fn (c SpoolBlockConfig) validate() ! {
	if c.max_records <= 0 || u64(c.max_records) > u64(max_u32) || c.max_block_samples <= 0
		|| c.max_block_samples > max_gorilla_block_samples || !c.canonical_unit.is_valid()
		|| c.quality_policy == .unset || c.loss_policy == .unset || c.durability == .unset
		|| c.recovery == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid block spool configuration')
	}
	c.gorilla.validate()!
	if c.max_block_bytes < min_one_sample_tsmb_bytes(c.gorilla.fallback_policy) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_block_bytes smaller than minimum 1-sample TSMB block')
	}
	min_bytes := min_block_spool_bytes(c.max_records, c.max_block_bytes)!
	if c.max_total_bytes < min_bytes || c.max_total_bytes > u64(max_int) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'block spool max_total_bytes outside valid range')
	}
}

fn block_cfg_to_spool_cfg(c SpoolBlockConfig) SpoolConfig {
	return SpoolConfig{
		max_samples:     c.max_records
		max_total_bytes: c.max_total_bytes
		canonical_unit:  c.canonical_unit
		quality_policy:  c.quality_policy
		loss_policy:     c.loss_policy
		durability:      c.durability
		recovery:        c.recovery
	}
}

fn build_block_spool_journal_config(c SpoolBlockConfig) journal.JournalConfig {
	return journal.JournalConfig{
		durability:       c.durability
		checksum:         .crc32c
		recovery:         c.recovery
		max_record_bytes: c.max_block_bytes
		max_total_bytes:  c.max_total_bytes
	}
}

// open_block_spool_memory creates an in-memory v2 block-enabled TelemetrySpool.
pub fn open_block_spool_memory(cfg SpoolBlockConfig) !TelemetrySpool {
	cfg.validate()!
	jcfg := build_block_spool_journal_config(cfg)
	mut j := journal.open_memory(jcfg) or { return map_spool_journal_err(err) }
	mut sp := init_spool_from_journal_with_blocks(mut j, block_cfg_to_spool_cfg(cfg),
		cfg.max_block_samples, cfg.max_block_bytes, cfg.gorilla) or {
		j.destroy()
		return err
	}
	return sp
}

// open_block_spool_file opens or creates a file-backed v2 block-enabled TelemetrySpool.
pub fn open_block_spool_file(path string, cfg SpoolBlockConfig) !TelemetrySpool {
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spool file path must not be empty')
	}
	cfg.validate()!
	jcfg := build_block_spool_journal_config(cfg)
	mut j := journal.open_file(path, jcfg) or { return map_spool_journal_err(err) }
	mut sp := init_spool_from_journal_with_blocks(mut j, block_cfg_to_spool_cfg(cfg),
		cfg.max_block_samples, cfg.max_block_bytes, cfg.gorilla) or {
		j.destroy()
		return err
	}
	return sp
}

// open_block_spool_memory_from_bytes opens an in-memory v2 block-enabled TelemetrySpool
// from raw journal bytes (supporting legacy v1 TSMP, v2 TSMB, and mixed v1+v2 logs).
pub fn open_block_spool_memory_from_bytes(raw []u8, cfg SpoolBlockConfig) !TelemetrySpool {
	cfg.validate()!
	jcfg := build_block_spool_journal_config(cfg)
	mut j := journal.open_memory_from_bytes(raw, jcfg) or { return map_spool_journal_err(err) }
	mut sp := init_spool_from_journal_with_blocks(mut j, block_cfg_to_spool_cfg(cfg),
		cfg.max_block_samples, cfg.max_block_bytes, cfg.gorilla) or {
		j.destroy()
		return err
	}
	return sp
}

// append_block validates and converts samples into canonical_unit, filters by
// quality_policy, encodes admitted samples as a compressed TSMB v2 Gorilla block,
// and persists it as one CRC32C-framed journal record obeying LossPolicy.
// SpoolStats accounts record-level outcomes (1 record per append_block call,
// preserving offered == appended + filtered_quality + dropped_newest + rejected_full).
pub fn (mut sp TelemetrySpool) append_block(samples []Sample) !SpoolMeta {
	sp.check_ready()!
	if !sp.block_enabled || sp.max_block_samples <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spool not configured for v2 TSMB blocks')
	}
	if samples.len <= 0 || samples.len > sp.max_block_samples {
		return errors.new_literal(err_invalid_input, .invalid_input, 'block sample count out of configured bounds')
	}

	mut admitted := []Sample{cap: samples.len}
	defer {
		unsafe { admitted.free() }
	}
	for s in samples {
		norm := s.convert(sp.cfg.canonical_unit)!
		if !quality_admitted(sp.cfg.quality_policy, norm.quality) {
			continue
		}
		admitted << norm
	}
	if admitted.len == 0 {
		sp.offered++
		sp.filtered_qual++
		return SpoolMeta{
			status: .filtered_quality
		}
	}

	enc := encode_tsmb_payload(admitted, sp.cfg.canonical_unit, u32(sp.cfg.max_samples),
		sp.gorilla_cfg)!
	defer {
		unsafe { enc.bytes.free() }
	}
	if u64(enc.bytes.len) > sp.max_block_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'encoded TSMB block exceeds max_block_bytes')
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
				meta := sp.j.append(enc.bytes) or { return sp.map_and_fence_err(err) }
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

	meta := sp.j.append(enc.bytes) or { return sp.map_and_fence_err(err) }
	sp.offered++
	sp.push_retained_seq(meta.seq)
	sp.appended++
	return SpoolMeta{
		status:      .appended
		journal_seq: meta.seq
		synced:      meta.synced
	}
}
