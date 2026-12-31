module telemetry

import base.errors
import math
import memory
import storage.pages

// On-disk binary format constants for TSGB v2 Gorilla time-series blocks.
pub const gorilla_block_magic = [u8(`T`), `S`, `G`, `B`]!
pub const gorilla_format_version = u16(2)
pub const gorilla_header_bytes = 44
pub const gorilla_restart_entry_bytes = 16
pub const max_gorilla_restart_interval = 4096
pub const max_gorilla_block_samples = 1_048_576

const gorilla_flag_monotonic_ts = u8(1)

// GorillaEncoding identifies the payload encoding mode of a TSGB v2 block.
// Zero value .unset fails closed.
pub enum GorillaEncoding {
	unset
	gorilla
	raw
}

// GorillaFallbackPolicy controls raw fallback behavior when encoding a TSGB v2 block.
// Zero value .unset fails closed.
pub enum GorillaFallbackPolicy {
	unset
	auto_raw
	force_gorilla
	force_raw
}

// GorillaConfig configures TSGB v2 Gorilla block encoding.
pub struct GorillaConfig {
pub:
	restart_interval int
	fallback_policy  GorillaFallbackPolicy
}

// validate verifies that GorillaConfig specifies explicit policy and restart interval bounds.
pub fn (c GorillaConfig) validate() ! {
	if c.fallback_policy == .unset || c.restart_interval <= 0
		|| c.restart_interval > max_gorilla_restart_interval {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid gorilla block configuration')
	}
}

// GorillaBlockHeader summarizes verified metadata of a TSGB v2 block.
pub struct GorillaBlockHeader {
pub:
	version          u16
	encoding         GorillaEncoding
	monotonic_ts     bool
	count            int
	restart_interval int
	restart_count    int
	payload_bytes    int
	crc32c           u32
	first_ts_ns      i64
	last_ts_ns       i64
}

// GorillaEncodeResult pairs a TSGB v2 block header with exact bytes written.
pub struct GorillaEncodeResult {
pub:
	header        GorillaBlockHeader
	bytes_written int
}

// GorillaBlock owns an encoded TSGB v2 binary block in a memory.Buffer[u8].
// Single owner; call destroy() idempotently under -gc none.
pub struct GorillaBlock {
	hdr GorillaBlockHeader
mut:
	buf         memory.Buffer[u8]
	byte_len    int
	initialized bool
}

// header returns the verified GorillaBlockHeader of b.
pub fn (b &GorillaBlock) header() GorillaBlockHeader {
	return if b.initialized { b.hdr } else { GorillaBlockHeader{} }
}

// len returns the encoded byte length of b (0 if uninitialized).
pub fn (b &GorillaBlock) len() int {
	return if b.initialized { b.byte_len } else { 0 }
}

// bytes_view returns a non-owning memory.View[u8] over b's encoded bytes.
pub fn (b &GorillaBlock) bytes_view() !memory.View[u8] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'gorilla block uninitialized')
	}
	return b.buf.view(0, b.byte_len) or { return map_mem_err(err) }
}

// copy_into copies b's encoded bytes into caller-supplied dst.
pub fn (b &GorillaBlock) copy_into(mut dst []u8) !int {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'gorilla block uninitialized')
	}
	if dst.len < b.byte_len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'destination slice too small for gorilla block')
	}
	v := b.buf.view(0, b.byte_len) or { return map_mem_err(err) }
	for i := 0; i < b.byte_len; i++ {
		dst[i] = v.at(i) or { return map_mem_err(err) }
	}
	return b.byte_len
}

// destroy releases b's owned buffer idempotently under -gc none.
pub fn (mut b GorillaBlock) destroy() {
	if !b.initialized {
		return
	}
	b.initialized = false
	b.byte_len = 0
	b.buf.destroy()
}

// GorillaDecodedBlock owns decoded timestamps_ns and bit-exact IEEE-754 f64 values.
// Single owner; call destroy() idempotently under -gc none.
pub struct GorillaDecodedBlock {
	hdr GorillaBlockHeader
mut:
	timestamps_ns memory.Buffer[i64]
	values        memory.Buffer[f64]
	count_val     int
	initialized   bool
}

// header returns the verified GorillaBlockHeader of d.
pub fn (d &GorillaDecodedBlock) header() GorillaBlockHeader {
	return if d.initialized { d.hdr } else { GorillaBlockHeader{} }
}

// len returns the number of decoded samples (0 if uninitialized).
pub fn (d &GorillaDecodedBlock) len() int {
	return if d.initialized { d.count_val } else { 0 }
}

// timestamps_ns_view returns a non-owning view of decoded i64 nanosecond timestamps.
pub fn (d &GorillaDecodedBlock) timestamps_ns_view() !memory.View[i64] {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'gorilla decoded block uninitialized')
	}
	return d.timestamps_ns.view(0, d.count_val) or { return map_mem_err(err) }
}

// values_view returns a non-owning view of decoded bit-exact f64 values.
pub fn (d &GorillaDecodedBlock) values_view() !memory.View[f64] {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'gorilla decoded block uninitialized')
	}
	return d.values.view(0, d.count_val) or { return map_mem_err(err) }
}

// destroy releases all owned buffers idempotently under -gc none.
pub fn (mut d GorillaDecodedBlock) destroy() {
	if !d.initialized {
		return
	}
	d.initialized = false
	d.count_val = 0
	d.timestamps_ns.destroy()
	d.values.destroy()
}

@[inline]
fn gorilla_clz64(x_in u64) int {
	mut x := x_in
	mut n := 0
	if (x & u64(0xffffffff00000000)) == 0 {
		n += 32
		x <<= 32
	}
	if (x & u64(0xffff000000000000)) == 0 {
		n += 16
		x <<= 16
	}
	if (x & u64(0xff00000000000000)) == 0 {
		n += 8
		x <<= 8
	}
	if (x & u64(0xf000000000000000)) == 0 {
		n += 4
		x <<= 4
	}
	if (x & u64(0xc000000000000000)) == 0 {
		n += 2
		x <<= 2
	}
	if (x & u64(0x8000000000000000)) == 0 {
		n += 1
	}
	return n
}

@[inline]
fn gorilla_ctz64(x_in u64) int {
	mut x := x_in
	mut n := 0
	if (x & u64(0x00000000ffffffff)) == 0 {
		n += 32
		x >>= 32
	}
	if (x & u64(0x000000000000ffff)) == 0 {
		n += 16
		x >>= 16
	}
	if (x & u64(0x00000000000000ff)) == 0 {
		n += 8
		x >>= 8
	}
	if (x & u64(0x000000000000000f)) == 0 {
		n += 4
		x >>= 4
	}
	if (x & u64(0x0000000000000003)) == 0 {
		n += 2
		x >>= 2
	}
	if (x & u64(0x0000000000000001)) == 0 {
		n += 1
	}
	return n
}

@[inline]
fn gorilla_checked_sub_i64(a i64, b i64) (i64, bool) {
	if b < 0 && a > max_i64 + b {
		return 0, false
	}
	if b > 0 && a < min_i64 + b {
		return 0, false
	}
	return a - b, true
}

@[inline]
fn gorilla_checked_add_i64(a i64, b i64) (i64, bool) {
	if b > 0 && a > max_i64 - b {
		return 0, false
	}
	if b < 0 && a < min_i64 - b {
		return 0, false
	}
	return a + b, true
}

// gorilla_raw_block_bytes returns the exact byte size of a raw-encoded TSGB v2 block.
pub fn gorilla_raw_block_bytes(count int) !int {
	if count <= 0 || count > max_gorilla_block_samples {
		return errors.new_literal(err_invalid_input, .invalid_input, 'gorilla sample count out of bounds')
	}
	return gorilla_header_bytes + count * 16
}

// gorilla_max_encoded_bytes returns the safe destination buffer ceiling for
// encode_gorilla_block_into for count samples under cfg.
pub fn gorilla_max_encoded_bytes(count int, cfg GorillaConfig) !int {
	cfg.validate()!
	if count <= 0 || count > max_gorilla_block_samples {
		return errors.new_literal(err_invalid_input, .invalid_input, 'gorilla sample count out of bounds')
	}
	if cfg.fallback_policy == .auto_raw || cfg.fallback_policy == .force_raw {
		return gorilla_header_bytes + count * 16
	}
	restarts := (count + cfg.restart_interval - 1) / cfg.restart_interval
	if restarts > 65535 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gorilla restart directory count exceeds u16 limit')
	}
	return gorilla_header_bytes + restarts * (gorilla_restart_entry_bytes + 16) + count * 20
}

fn gorilla_compute_crc32c(raw []u8, total_len int) u32 {
	mut state := pages.crc32c_init()
	hdr_a := unsafe { raw[0..20] }
	state = pages.crc32c_update(state, hdr_a)
	hdr_b := unsafe { raw[24..total_len] }
	state = pages.crc32c_update(state, hdr_b)
	return pages.crc32c_finalize(state)
}

struct GorillaBitWriter {
mut:
	dst        []u8
	pos        int
	limit      int
	acc        u64
	nbits      int
	total_bits int
	overflowed bool
}

@[inline]
fn (mut w GorillaBitWriter) write_bits_small(val u64, count int) {
	// Precondition: 1 <= count <= 63.
	if w.overflowed {
		return
	}
	masked := val & ((u64(1) << u64(count)) - u64(1))
	if w.nbits + count < 64 {
		w.acc |= masked << u64(64 - w.nbits - count)
		w.nbits += count
		w.total_bits += count
		return
	}
	if w.pos + 8 > w.limit {
		// Flush byte-by-byte when close to limit so tight buffers are never exceeded prematurely.
		rem := 64 - w.nbits
		overflow := count - rem
		mut word := w.acc | (masked >> u64(overflow))
		for _ in 0 .. 8 {
			if w.pos >= w.limit {
				w.overflowed = true
				return
			}
			w.dst[w.pos] = u8(word >> 56)
			w.pos++
			word <<= 8
		}
		w.acc = if overflow == 0 { u64(0) } else { masked << u64(64 - overflow) }
		w.nbits = overflow
		w.total_bits += count
		return
	}
	rem := 64 - w.nbits
	overflow := count - rem
	word := w.acc | (masked >> u64(overflow))
	p := w.pos
	w.dst[p] = u8(word >> 56)
	w.dst[p + 1] = u8(word >> 48)
	w.dst[p + 2] = u8(word >> 40)
	w.dst[p + 3] = u8(word >> 32)
	w.dst[p + 4] = u8(word >> 24)
	w.dst[p + 5] = u8(word >> 16)
	w.dst[p + 6] = u8(word >> 8)
	w.dst[p + 7] = u8(word)
	w.pos = p + 8
	w.acc = if overflow == 0 { u64(0) } else { masked << u64(64 - overflow) }
	w.nbits = overflow
	w.total_bits += count
}

@[inline]
fn (mut w GorillaBitWriter) write_bits(val u64, count int) {
	if count == 64 {
		w.write_bits_small(val >> 32, 32)
		w.write_bits_small(val & u64(0xffffffff), 32)
		return
	}
	w.write_bits_small(val, count)
}

fn (mut w GorillaBitWriter) flush_aligned() bool {
	if w.overflowed {
		return false
	}
	for w.nbits > 0 {
		if w.pos >= w.limit {
			w.overflowed = true
			return false
		}
		w.dst[w.pos] = u8(w.acc >> 56)
		w.pos++
		w.acc <<= 8
		w.nbits = if w.nbits > 8 { w.nbits - 8 } else { 0 }
	}
	w.acc = 0
	w.nbits = 0
	return true
}

struct GorillaBitReader {
	src        []u8
	end_byte   int
	total_bits int
mut:
	pos       int
	acc       u64
	nbits     int
	bits_read int
}

fn new_gorilla_bit_reader(src []u8, start_byte int, end_byte int, total_bits int) GorillaBitReader {
	mut r := GorillaBitReader{
		src:        src
		end_byte:   end_byte
		total_bits: total_bits
		pos:        start_byte
	}
	r.refill()
	return r
}

@[inline]
fn (mut r GorillaBitReader) refill() {
	if r.nbits <= 0 && r.pos + 8 <= r.end_byte {
		p := r.pos
		r.acc = (u64(r.src[p]) << 56) | (u64(r.src[p + 1]) << 48) | (u64(r.src[p + 2]) << 40) | (u64(r.src[p + 3]) << 32) | (u64(r.src[p + 4]) << 24) | (u64(r.src[p + 5]) << 16) | (u64(r.src[p + 6]) << 8) | u64(r.src[p + 7])
		r.pos = p + 8
		r.nbits = 64
		return
	}
	for r.nbits <= 56 && r.pos < r.end_byte {
		r.acc |= u64(r.src[r.pos]) << u64(56 - r.nbits)
		r.pos++
		r.nbits += 8
	}
}

@[inline]
fn (mut r GorillaBitReader) read_bit() !u64 {
	if r.bits_read >= r.total_bits {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'truncated gorilla bitstream')
	}
	if r.nbits == 0 {
		r.refill()
		if r.nbits == 0 {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'truncated gorilla bitstream')
		}
	}
	bit := r.acc >> 63
	r.acc <<= 1
	r.nbits--
	r.bits_read++
	return bit
}

@[inline]
fn (mut r GorillaBitReader) read_bits_small(count int) !u64 {
	// Precondition: 1 <= count <= 63.
	if r.bits_read + count > r.total_bits {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'truncated gorilla bitstream')
	}
	if r.nbits < count {
		if r.nbits == 0 {
			r.refill()
			if r.nbits < count {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'truncated gorilla bitstream')
			}
		} else {
			hi_cnt := r.nbits
			lo_cnt := count - hi_cnt
			hi := r.acc >> u64(64 - hi_cnt)
			r.acc = 0
			r.nbits = 0
			r.refill()
			if r.nbits < lo_cnt {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'truncated gorilla bitstream')
			}
			lo := r.acc >> u64(64 - lo_cnt)
			r.acc <<= u64(lo_cnt)
			r.nbits -= lo_cnt
			r.bits_read += count
			return (hi << u64(lo_cnt)) | lo
		}
	}
	val := r.acc >> u64(64 - count)
	r.acc <<= u64(count)
	r.nbits -= count
	r.bits_read += count
	return val
}

@[inline]
fn (mut r GorillaBitReader) read_bits(count int) !u64 {
	if count == 64 {
		hi := r.read_bits_small(32)!
		lo := r.read_bits_small(32)!
		return (hi << 32) | lo
	}
	return r.read_bits_small(count)
}

fn (r &GorillaBitReader) verify_segment_end() ! {
	if r.bits_read != r.total_bits {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla segment trailing unread bits')
	}
	if r.pos != r.end_byte {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla segment trailing unread bytes')
	}
	// All remaining padding bits in accumulator must be 0.
	if r.acc != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla segment non-zero padding bits')
	}
}

fn write_gorilla_header(mut dst []u8, hdr GorillaBlockHeader) {
	dst[0] = gorilla_block_magic[0]
	dst[1] = gorilla_block_magic[1]
	dst[2] = gorilla_block_magic[2]
	dst[3] = gorilla_block_magic[3]
	write_u16_le(mut dst, 4, gorilla_format_version)
	dst[6] = match hdr.encoding {
		.gorilla { u8(1) }
		.raw { u8(2) }
		.unset { u8(0) }
	}
	dst[7] = if hdr.monotonic_ts { gorilla_flag_monotonic_ts } else { u8(0) }
	write_u32_le(mut dst, 8, u32(hdr.count))
	write_u16_le(mut dst, 12, u16(hdr.restart_interval))
	write_u16_le(mut dst, 14, u16(hdr.restart_count))
	write_u32_le(mut dst, 16, u32(hdr.payload_bytes))
	write_u32_le(mut dst, 20, u32(0))
	write_u64_le(mut dst, 24, u64(hdr.first_ts_ns))
	write_u64_le(mut dst, 32, u64(hdr.last_ts_ns))
	write_u32_le(mut dst, 40, u32(0))
}

fn encode_raw_payload(timestamps_ns []i64, values []f64, monotonic_ts bool, cfg GorillaConfig, mut dst []u8) GorillaEncodeResult {
	n := timestamps_ns.len
	payload_bytes := n * 16
	total_bytes := gorilla_header_bytes + payload_bytes
	mut off := gorilla_header_bytes
	for i := 0; i < n; i++ {
		write_u64_le(mut dst, off, u64(timestamps_ns[i]))
		off += 8
	}
	for i := 0; i < n; i++ {
		write_u64_le(mut dst, off, math.f64_bits(values[i]))
		off += 8
	}
	mut hdr := GorillaBlockHeader{
		version:          gorilla_format_version
		encoding:         .raw
		monotonic_ts:     monotonic_ts
		count:            n
		restart_interval: cfg.restart_interval
		restart_count:    0
		payload_bytes:    payload_bytes
		first_ts_ns:      timestamps_ns[0]
		last_ts_ns:       timestamps_ns[n - 1]
	}
	write_gorilla_header(mut dst, hdr)
	crc := gorilla_compute_crc32c(dst, total_bytes)
	write_u32_le(mut dst, 20, crc)
	return GorillaEncodeResult{
		header:        GorillaBlockHeader{
			version:          hdr.version
			encoding:         hdr.encoding
			monotonic_ts:     hdr.monotonic_ts
			count:            hdr.count
			restart_interval: hdr.restart_interval
			restart_count:    hdr.restart_count
			payload_bytes:    hdr.payload_bytes
			crc32c:           crc
			first_ts_ns:      hdr.first_ts_ns
			last_ts_ns:       hdr.last_ts_ns
		}
		bytes_written: total_bytes
	}
}

// encode_gorilla_block_into encodes (timestamps_ns, values) into caller-supplied dst
// as a TSGB v2 block, preserving exact IEEE-754 u64 bits (including -0.0, Inf, NaN)
// and automatically falling back to raw mode under GorillaFallbackPolicy.auto_raw.
pub fn encode_gorilla_block_into(timestamps_ns []i64, values []f64, cfg GorillaConfig, mut dst []u8) !GorillaEncodeResult {
	cfg.validate()!
	n := timestamps_ns.len
	if n <= 0 || n != values.len || n > max_gorilla_block_samples {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid gorilla input slice lengths')
	}
	min_dst := gorilla_max_encoded_bytes(n, cfg)!
	if dst.len < min_dst {
		return errors.new_literal(err_invalid_input, .invalid_input, 'destination slice too small for gorilla block')
	}

	mut monotonic_ts := true
	for i := 1; i < n; i++ {
		if timestamps_ns[i] < timestamps_ns[i - 1] {
			monotonic_ts = false
			break
		}
	}

	if cfg.fallback_policy == .force_raw {
		return encode_raw_payload(timestamps_ns, values, monotonic_ts, cfg, mut dst)
	}

	restarts := (n + cfg.restart_interval - 1) / cfg.restart_interval
	if restarts > 65535 {
		if cfg.fallback_policy == .auto_raw {
			return encode_raw_payload(timestamps_ns, values, monotonic_ts, cfg, mut dst)
		}
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gorilla restart directory count exceeds u16 limit')
	}

	raw_payload_bytes := n * 16
	dir_bytes := restarts * gorilla_restart_entry_bytes
	if cfg.fallback_policy == .auto_raw && dir_bytes >= raw_payload_bytes {
		return encode_raw_payload(timestamps_ns, values, monotonic_ts, cfg, mut dst)
	}

	stream_base := gorilla_header_bytes + dir_bytes
	stream_limit := if cfg.fallback_policy == .auto_raw {
		gorilla_header_bytes + raw_payload_bytes
	} else {
		dst.len
	}

	mut cur_pos := stream_base
	mut fell_back := false
	for r := 0; r < restarts; r++ {
		seg_start := r * cfg.restart_interval
		mut seg_end := seg_start + cfg.restart_interval
		if seg_end > n {
			seg_end = n
		}
		if cur_pos + 8 > stream_limit {
			fell_back = true
			break
		}
		seg_rel_off := cur_pos - stream_base
		ts0 := timestamps_ns[seg_start]
		v0_bits := math.f64_bits(values[seg_start])
		write_u64_le(mut dst, cur_pos, v0_bits)
		cur_pos += 8

		mut bw := GorillaBitWriter{
			dst:   dst
			pos:   cur_pos
			limit: stream_limit
		}
		mut prev_ts := ts0
		mut prev_delta := i64(0)
		mut prev_bits := v0_bits
		mut prev_lead := u8(255)
		mut prev_trail := u8(0)

		for i := seg_start + 1; i < seg_end; i++ {
			cur_ts := timestamps_ns[i]
			delta, ok_d := gorilla_checked_sub_i64(cur_ts, prev_ts)
			if ok_d {
				dod, ok_dod := gorilla_checked_sub_i64(delta, prev_delta)
				if ok_dod {
					if dod == 0 {
						bw.write_bits_small(0, 1)
					} else if dod >= -63 && dod <= 64 {
						bw.write_bits_small(0b10, 2)
						bw.write_bits_small(u64(dod + 63), 7)
					} else if dod >= -255 && dod <= 256 {
						bw.write_bits_small(0b110, 3)
						bw.write_bits_small(u64(dod + 255), 9)
					} else if dod >= -2047 && dod <= 2048 {
						bw.write_bits_small(0b1110, 4)
						bw.write_bits_small(u64(dod + 2047), 12)
					} else if dod >= -2147483647 && dod <= 2147483648 {
						bw.write_bits_small(0b11110, 5)
						bw.write_bits_small(u64(dod + 2147483647), 32)
					} else {
						bw.write_bits_small(0b11111, 5)
						bw.write_bits(u64(cur_ts), 64)
					}
					prev_delta = delta
				} else {
					bw.write_bits_small(0b11111, 5)
					bw.write_bits(u64(cur_ts), 64)
					prev_delta = delta
				}
			} else {
				bw.write_bits_small(0b11111, 5)
				bw.write_bits(u64(cur_ts), 64)
				prev_delta = 0
			}
			prev_ts = cur_ts

			cur_bits := math.f64_bits(values[i])
			xor_val := cur_bits ^ prev_bits
			if xor_val == 0 {
				bw.write_bits_small(0, 1)
			} else {
				lead := gorilla_clz64(xor_val)
				trail := gorilla_ctz64(xor_val)
				if prev_lead != 255 && lead >= int(prev_lead) && trail >= int(prev_trail) {
					sig_bits := 64 - int(prev_lead) - int(prev_trail)
					bw.write_bits_small(0b10, 2)
					bw.write_bits(xor_val >> u64(prev_trail), sig_bits)
				} else {
					clamped_lead := if lead > 31 { 31 } else { lead }
					sig_bits := 64 - clamped_lead - trail
					bw.write_bits_small(0b11, 2)
					bw.write_bits_small(u64(clamped_lead), 5)
					bw.write_bits_small(u64(sig_bits - 1), 6)
					bw.write_bits(xor_val >> u64(trail), sig_bits)
					prev_lead = u8(clamped_lead)
					prev_trail = u8(trail)
				}
			}
			prev_bits = cur_bits

			if bw.overflowed {
				fell_back = true
				break
			}
		}

		if fell_back || !bw.flush_aligned() {
			fell_back = true
			break
		}
		cur_pos = bw.pos

		dir_off := gorilla_header_bytes + r * gorilla_restart_entry_bytes
		write_u32_le(mut dst, dir_off, u32(seg_rel_off))
		write_u32_le(mut dst, dir_off + 4, u32(bw.total_bits))
		write_u64_le(mut dst, dir_off + 8, u64(ts0))
	}

	payload_bytes := cur_pos - gorilla_header_bytes
	if fell_back || (cfg.fallback_policy == .auto_raw && payload_bytes >= raw_payload_bytes) {
		if cfg.fallback_policy == .auto_raw {
			return encode_raw_payload(timestamps_ns, values, monotonic_ts, cfg, mut dst)
		}
		return errors.new_literal(err_invalid_input, .invalid_input, 'destination slice too small for forced gorilla block')
	}

	total_bytes := gorilla_header_bytes + payload_bytes
	hdr := GorillaBlockHeader{
		version:          gorilla_format_version
		encoding:         .gorilla
		monotonic_ts:     monotonic_ts
		count:            n
		restart_interval: cfg.restart_interval
		restart_count:    restarts
		payload_bytes:    payload_bytes
		first_ts_ns:      timestamps_ns[0]
		last_ts_ns:       timestamps_ns[n - 1]
	}
	write_gorilla_header(mut dst, hdr)
	crc := gorilla_compute_crc32c(dst, total_bytes)
	write_u32_le(mut dst, 20, crc)
	return GorillaEncodeResult{
		header:        GorillaBlockHeader{
			version:          hdr.version
			encoding:         hdr.encoding
			monotonic_ts:     hdr.monotonic_ts
			count:            hdr.count
			restart_interval: hdr.restart_interval
			restart_count:    hdr.restart_count
			payload_bytes:    hdr.payload_bytes
			crc32c:           crc
			first_ts_ns:      hdr.first_ts_ns
			last_ts_ns:       hdr.last_ts_ns
		}
		bytes_written: total_bytes
	}
}

// encode_gorilla_block encodes (timestamps_ns, values) into an owned GorillaBlock
// backed by a tightly-sized memory.Buffer[u8]. Call destroy() under -gc none.
pub fn encode_gorilla_block(timestamps_ns []i64, values []f64, cfg GorillaConfig) !GorillaBlock {
	cfg.validate()!
	n := timestamps_ns.len
	if n <= 0 || n != values.len || n > max_gorilla_block_samples {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid gorilla input slice lengths')
	}
	max_bytes := gorilla_max_encoded_bytes(n, cfg)!
	mut scratch := []u8{len: max_bytes, cap: max_bytes}
	defer {
		unsafe { scratch.free() }
	}
	res := encode_gorilla_block_into(timestamps_ns, values, cfg, mut scratch)!
	mut buf := memory.buffer[u8](res.bytes_written) or { return map_mem_err(err) }
	mut ok := false
	defer {
		if !ok {
			buf.destroy()
		}
	}
	for i := 0; i < res.bytes_written; i++ {
		buf.set(i, scratch[i]) or { return map_mem_err(err) }
	}
	ok = true
	return GorillaBlock{
		hdr:         res.header
		buf:         buf
		byte_len:    res.bytes_written
		initialized: true
	}
}

// inspect_gorilla_block validates magic, version, header invariants, exact byte length,
// and CRC32C checksum of a TSGB v2 block without decoding its samples.
pub fn inspect_gorilla_block(raw []u8) !GorillaBlockHeader {
	if raw.len < gorilla_header_bytes {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla block shorter than header')
	}
	if raw[0] != gorilla_block_magic[0] || raw[1] != gorilla_block_magic[1]
		|| raw[2] != gorilla_block_magic[2] || raw[3] != gorilla_block_magic[3] {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid gorilla block magic')
	}
	ver := read_u16_le(raw, 4)
	if ver != gorilla_format_version {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'unsupported gorilla block version')
	}
	enc := match raw[6] {
		1 { GorillaEncoding.gorilla }
		2 { GorillaEncoding.raw }
		else {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid gorilla encoding tag')
		}
	}
	flags := raw[7]
	if (flags & ~gorilla_flag_monotonic_ts) != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid gorilla header flags')
	}
	monotonic_ts := (flags & gorilla_flag_monotonic_ts) != 0
	count_u32 := read_u32_le(raw, 8)
	if count_u32 == 0 || count_u32 > u32(max_gorilla_block_samples) {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid gorilla sample count')
	}
	count := int(count_u32)
	restart_interval := int(read_u16_le(raw, 12))
	if restart_interval <= 0 || restart_interval > max_gorilla_restart_interval {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid gorilla restart_interval')
	}
	restart_count := int(read_u16_le(raw, 14))
	payload_u32 := read_u32_le(raw, 16)
	if read_u32_le(raw, 40) != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'non-zero gorilla reserved header field')
	}
	if u64(gorilla_header_bytes) + u64(payload_u32) != u64(raw.len) {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla block payload length mismatch')
	}
	stored_crc := read_u32_le(raw, 20)
	actual_crc := gorilla_compute_crc32c(raw, raw.len)
	if stored_crc != actual_crc {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla block CRC32C mismatch')
	}
	first_ts_ns := i64(read_u64_le(raw, 24))
	last_ts_ns := i64(read_u64_le(raw, 32))
	if count == 1 && first_ts_ns != last_ts_ns {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla single-sample timestamp bounds mismatch')
	}
	if monotonic_ts && last_ts_ns < first_ts_ns {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla monotonic header timestamp bounds inverted')
	}
	if enc == .raw {
		if restart_count != 0 || payload_u32 != u32(count * 16) {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid raw gorilla block geometry')
		}
		raw_first := i64(read_u64_le(raw, gorilla_header_bytes))
		raw_last := i64(read_u64_le(raw, gorilla_header_bytes + (count - 1) * 8))
		if raw_first != first_ts_ns || raw_last != last_ts_ns {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla raw header timestamp bounds mismatch')
		}
		if monotonic_ts {
			mut prev_t := raw_first
			for i := 1; i < count; i++ {
				t := i64(read_u64_le(raw, gorilla_header_bytes + i * 8))
				if t < prev_t {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla raw block violates monotonic_ts header flag')
				}
				prev_t = t
			}
		}
	} else {
		expected_restarts := (count + restart_interval - 1) / restart_interval
		if restart_count != expected_restarts || restart_count <= 0 {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid gorilla restart_count')
		}
		dir_bytes := u64(restart_count) * u64(gorilla_restart_entry_bytes)
		if u64(payload_u32) < dir_bytes + u64(restart_count) * u64(8) {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'truncated gorilla restart directory or segments')
		}
		stream_len := u64(payload_u32) - dir_bytes
		mut expected_off := u64(0)
		mut prev_dir_ts := i64(0)
		for r := 0; r < restart_count; r++ {
			dir_off := gorilla_header_bytes + r * gorilla_restart_entry_bytes
			seg_rel_off := u64(read_u32_le(raw, dir_off))
			seg_bit_len := u64(read_u32_le(raw, dir_off + 4))
			ts0 := i64(read_u64_le(raw, dir_off + 8))
			if seg_rel_off != expected_off {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla segment boundary mismatch')
			}
			seg_start := r * restart_interval
			seg_end := if seg_start + restart_interval > count {
				count
			} else {
				seg_start + restart_interval
			}
			seg_len := seg_end - seg_start
			if seg_len == 1 && seg_bit_len != 0 {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla single-sample segment has non-zero bit length')
			}
			bit_bytes := (seg_bit_len + u64(7)) / u64(8)
			seg_bytes := u64(8) + bit_bytes
			if seg_bytes > stream_len - expected_off {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla segment offset out of bounds')
			}
			expected_off += seg_bytes
			if r == 0 && ts0 != first_ts_ns {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla first segment timestamp mismatch')
			}
			if r == restart_count - 1 && seg_len == 1 && ts0 != last_ts_ns {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla final segment timestamp mismatch')
			}
			if monotonic_ts {
				if r > 0 && ts0 < prev_dir_ts {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla restart directory violates monotonic_ts header flag')
				}
				if ts0 > last_ts_ns {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla restart timestamp exceeds header last_ts_ns')
				}
			}
			prev_dir_ts = ts0
		}
		if expected_off != stream_len {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla trailing bytes after final segment')
		}
	}
	return GorillaBlockHeader{
		version:          ver
		encoding:         enc
		monotonic_ts:     monotonic_ts
		count:            count
		restart_interval: restart_interval
		restart_count:    restart_count
		payload_bytes:    int(payload_u32)
		crc32c:           stored_crc
		first_ts_ns:      first_ts_ns
		last_ts_ns:       last_ts_ns
	}
}

fn decode_gorilla_segment(raw []u8, hdr GorillaBlockHeader, seg_idx int, skip_in_seg int, mut out_ts []i64, mut out_vals []f64, out_base int) !int {
	return scan_gorilla_segment(raw, hdr, seg_idx, GorillaSegmentScan{
		skip: skip_in_seg
	}, mut out_ts, mut out_vals, out_base)
}

struct GorillaSegmentScan {
	skip       int
	min_ts_ns  i64 = min_i64
	count_only bool
}

fn scan_gorilla_segment(raw []u8, hdr GorillaBlockHeader, seg_idx int, scan GorillaSegmentScan, mut out_ts []i64, mut out_vals []f64, out_base int) !int {
	dir_bytes := hdr.restart_count * gorilla_restart_entry_bytes
	stream_base := gorilla_header_bytes + dir_bytes
	stream_len := u64(hdr.payload_bytes - dir_bytes)

	dir_off := gorilla_header_bytes + seg_idx * gorilla_restart_entry_bytes
	seg_rel_off_u64 := u64(read_u32_le(raw, dir_off))
	seg_bit_len_u64 := u64(read_u32_le(raw, dir_off + 4))
	ts0 := i64(read_u64_le(raw, dir_off + 8))

	seg_start := seg_idx * hdr.restart_interval
	mut seg_end := seg_start + hdr.restart_interval
	if seg_end > hdr.count {
		seg_end = hdr.count
	}
	seg_len := seg_end - seg_start
	bit_bytes_u64 := (seg_bit_len_u64 + u64(7)) / u64(8)
	if seg_rel_off_u64 > stream_len || u64(8) + bit_bytes_u64 > stream_len - seg_rel_off_u64 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla segment offset out of bounds')
	}
	seg_end_off_u64 := seg_rel_off_u64 + u64(8) + bit_bytes_u64
	if seg_idx + 1 < hdr.restart_count {
		next_off := u64(read_u32_le(raw, dir_off + gorilla_restart_entry_bytes))
		if seg_end_off_u64 != next_off {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla segment boundary mismatch')
		}
	} else if seg_end_off_u64 != stream_len {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla trailing bytes after final segment')
	}
	if seg_idx == 0 && seg_rel_off_u64 != 0 {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla first segment offset must be zero')
	}

	seg_rel_off := int(seg_rel_off_u64)
	seg_bit_len := int(seg_bit_len_u64)
	bit_bytes := int(bit_bytes_u64)
	abs_off := stream_base + seg_rel_off
	v0_bits := read_u64_le(raw, abs_off)
	mut br := new_gorilla_bit_reader(raw, abs_off + 8, abs_off + 8 + bit_bytes, seg_bit_len)

	mut written := 0
	if scan.skip == 0 && ts0 >= scan.min_ts_ns {
		if !scan.count_only {
			out_ts[out_base] = ts0
			out_vals[out_base] = math.f64_from_bits(v0_bits)
		}
		written = 1
	}

	mut prev_ts := ts0
	mut prev_delta := i64(0)
	mut prev_bits := v0_bits
	mut prev_lead := u8(255)
	mut prev_trail := u8(0)

	for j := 1; j < seg_len; j++ {
		mut cur_ts := i64(0)
		b0 := br.read_bit()!
		if b0 == 0 {
			next_ts, ok_t := gorilla_checked_add_i64(prev_ts, prev_delta)
			if !ok_t {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla timestamp overflow on dod=0')
			}
			cur_ts = next_ts
		} else {
			b1 := br.read_bit()!
			if b1 == 0 {
				raw_dod := br.read_bits_small(7)!
				dod := i64(raw_dod) - 63
				next_d, ok_d := gorilla_checked_add_i64(prev_delta, dod)
				if !ok_d {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla delta overflow')
				}
				next_ts, ok_t := gorilla_checked_add_i64(prev_ts, next_d)
				if !ok_t {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla timestamp overflow')
				}
				prev_delta = next_d
				cur_ts = next_ts
			} else {
				b2 := br.read_bit()!
				if b2 == 0 {
					raw_dod := br.read_bits_small(9)!
					dod := i64(raw_dod) - 255
					next_d, ok_d := gorilla_checked_add_i64(prev_delta, dod)
					if !ok_d {
						return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla delta overflow')
					}
					next_ts, ok_t := gorilla_checked_add_i64(prev_ts, next_d)
					if !ok_t {
						return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla timestamp overflow')
					}
					prev_delta = next_d
					cur_ts = next_ts
				} else {
					b3 := br.read_bit()!
					if b3 == 0 {
						raw_dod := br.read_bits_small(12)!
						dod := i64(raw_dod) - 2047
						next_d, ok_d := gorilla_checked_add_i64(prev_delta, dod)
						if !ok_d {
							return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla delta overflow')
						}
						next_ts, ok_t := gorilla_checked_add_i64(prev_ts, next_d)
						if !ok_t {
							return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla timestamp overflow')
						}
						prev_delta = next_d
						cur_ts = next_ts
					} else {
						b4 := br.read_bit()!
						if b4 == 0 {
							raw_dod := br.read_bits_small(32)!
							dod := i64(raw_dod) - 2147483647
							next_d, ok_d := gorilla_checked_add_i64(prev_delta, dod)
							if !ok_d {
								return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla delta overflow')
							}
							next_ts, ok_t := gorilla_checked_add_i64(prev_ts, next_d)
							if !ok_t {
								return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla timestamp overflow')
							}
							prev_delta = next_d
							cur_ts = next_ts
						} else {
							raw_ts := br.read_bits(64)!
							cur_ts = i64(raw_ts)
							delta, ok_d := gorilla_checked_sub_i64(cur_ts, prev_ts)
							prev_delta = if ok_d { delta } else { i64(0) }
						}
					}
				}
			}
		}
		if hdr.monotonic_ts && cur_ts < prev_ts {
			return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla block violates monotonic_ts header flag')
		}
		prev_ts = cur_ts

		mut cur_bits := prev_bits
		vb0 := br.read_bit()!
		if vb0 != 0 {
			vb1 := br.read_bit()!
			if vb1 == 0 {
				if prev_lead == 255 {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla value control 10 before window initialization')
				}
				sig_bits := 64 - int(prev_lead) - int(prev_trail)
				if sig_bits <= 0 || sig_bits > 64 {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'invalid gorilla previous xor window')
				}
				sig := br.read_bits(sig_bits)!
				cur_bits = prev_bits ^ (sig << u64(prev_trail))
			} else {
				lead := int(br.read_bits_small(5)!)
				sig_bits := int(br.read_bits_small(6)!) + 1
				if lead + sig_bits > 64 {
					return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla xor lead + sig_bits exceeds 64')
				}
				trail := 64 - lead - sig_bits
				sig := br.read_bits(sig_bits)!
				cur_bits = prev_bits ^ (sig << u64(trail))
				prev_lead = u8(lead)
				prev_trail = u8(trail)
			}
		}
		prev_bits = cur_bits

		if j >= scan.skip && cur_ts >= scan.min_ts_ns {
			if !scan.count_only {
				out_ts[out_base + written] = cur_ts
				out_vals[out_base + written] = math.f64_from_bits(cur_bits)
			}
			written++
		}
	}

	br.verify_segment_end()!
	if seg_idx + 1 < hdr.restart_count {
		if hdr.monotonic_ts {
			next_ts0 := i64(read_u64_le(raw, dir_off + gorilla_restart_entry_bytes + 8))
			if prev_ts > next_ts0 {
				return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla block violates monotonic_ts across segment boundary')
			}
		}
	} else if prev_ts != hdr.last_ts_ns {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla header timestamp bounds mismatch')
	}
	return written
}

fn verify_gorilla_segments(raw []u8, hdr GorillaBlockHeader) ! {
	if hdr.encoding != .gorilla {
		return
	}
	mut empty_ts := []i64{}
	mut empty_vals := []f64{}
	for r := 0; r < hdr.restart_count; r++ {
		seg_start := r * hdr.restart_interval
		seg_end := if seg_start + hdr.restart_interval > hdr.count {
			hdr.count
		} else {
			seg_start + hdr.restart_interval
		}
		seg_len := seg_end - seg_start
		_ = decode_gorilla_segment(raw, hdr, r, seg_len, mut empty_ts, mut empty_vals, 0)!
	}
}

// decode_gorilla_block_into decodes a verified TSGB v2 block into caller-supplied
// slices with bit-exact IEEE-754 u64 parity (preserving -0.0, Inf, NaN payloads).
pub fn decode_gorilla_block_into(raw []u8, mut out_ts []i64, mut out_vals []f64) !GorillaBlockHeader {
	hdr := inspect_gorilla_block(raw)!
	if out_ts.len < hdr.count || out_vals.len < hdr.count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'destination slices too small for gorilla decode')
	}
	if hdr.encoding == .raw {
		mut ts_off := gorilla_header_bytes
		mut val_off := gorilla_header_bytes + hdr.count * 8
		for i := 0; i < hdr.count; i++ {
			out_ts[i] = i64(read_u64_le(raw, ts_off))
			out_vals[i] = math.f64_from_bits(read_u64_le(raw, val_off))
			ts_off += 8
			val_off += 8
		}
		return hdr
	}

	verify_gorilla_segments(raw, hdr)!
	mut written := 0
	for r := 0; r < hdr.restart_count; r++ {
		w := decode_gorilla_segment(raw, hdr, r, 0, mut out_ts, mut out_vals, written)!
		written += w
	}
	if written != hdr.count {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla decoded sample count mismatch')
	}
	if out_ts[0] != hdr.first_ts_ns || out_ts[hdr.count - 1] != hdr.last_ts_ns {
		return errors.new_literal(err_corrupt_spool, .corrupt, 'gorilla header timestamp bounds mismatch')
	}
	return hdr
}

// decode_gorilla_block decodes a verified TSGB v2 block into an owned GorillaDecodedBlock.
// Call destroy() idempotently under -gc none.
pub fn decode_gorilla_block(raw []u8) !GorillaDecodedBlock {
	hdr := inspect_gorilla_block(raw)!
	mut out_ts := []i64{len: hdr.count, cap: hdr.count}
	mut out_vals := []f64{len: hdr.count, cap: hdr.count}
	defer {
		unsafe {
			out_ts.free()
			out_vals.free()
		}
	}
	_ = decode_gorilla_block_into(raw, mut out_ts, mut out_vals)!

	mut ts_buf := memory.buffer[i64](hdr.count) or { return map_mem_err(err) }
	mut val_buf := memory.Buffer[f64]{}
	mut ok := false
	defer {
		if !ok {
			ts_buf.destroy()
			val_buf.destroy()
		}
	}
	val_buf = memory.buffer[f64](hdr.count) or { return map_mem_err(err) }
	for i := 0; i < hdr.count; i++ {
		ts_buf.set(i, out_ts[i]) or { return map_mem_err(err) }
		val_buf.set(i, out_vals[i]) or { return map_mem_err(err) }
	}
	ok = true
	return GorillaDecodedBlock{
		hdr:           hdr
		timestamps_ns: ts_buf
		values:        val_buf
		count_val:     hdr.count
		initialized:   true
	}
}

// seek_gorilla_index_into locates the restart segment covering start_index via
// the restart directory, verifies block integrity (CRC32C + all segments, O(N))
// before mutating destinations, and decodes samples [start_index .. count) into
// out_ts/out_vals, returning the number of samples written.
pub fn seek_gorilla_index_into(raw []u8, start_index int, mut out_ts []i64, mut out_vals []f64) !int {
	hdr := inspect_gorilla_block(raw)!
	if start_index < 0 || start_index >= hdr.count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'gorilla seek start_index out of bounds')
	}
	rem := hdr.count - start_index
	if out_ts.len < rem || out_vals.len < rem {
		return errors.new_literal(err_invalid_input, .invalid_input, 'destination slices too small for gorilla seek')
	}
	if hdr.encoding == .raw {
		mut ts_off := gorilla_header_bytes + start_index * 8
		mut val_off := gorilla_header_bytes + hdr.count * 8 + start_index * 8
		for i := 0; i < rem; i++ {
			out_ts[i] = i64(read_u64_le(raw, ts_off))
			out_vals[i] = math.f64_from_bits(read_u64_le(raw, val_off))
			ts_off += 8
			val_off += 8
		}
		return rem
	}
	verify_gorilla_segments(raw, hdr)!
	start_seg := start_index / hdr.restart_interval
	skip_in_seg := start_index % hdr.restart_interval
	mut written := 0
	for r := start_seg; r < hdr.restart_count; r++ {
		skip := if r == start_seg { skip_in_seg } else { 0 }
		w := decode_gorilla_segment(raw, hdr, r, skip, mut out_ts, mut out_vals, written)!
		written += w
	}
	return written
}

// seek_gorilla_timestamp_into decodes all samples with ts_ns >= min_ts_ns into
// out_ts/out_vals, returning the number of matching samples written.
// Locates the starting segment via binary search over the restart directory when
// monotonic_ts is true (or over raw timestamps), while verifying CRC32C and full
// block integrity (O(N)) before mutating caller destinations.
pub fn seek_gorilla_timestamp_into(raw []u8, min_ts_ns i64, mut out_ts []i64, mut out_vals []f64) !int {
	hdr := inspect_gorilla_block(raw)!
	if hdr.encoding == .raw {
		if hdr.monotonic_ts {
			if min_ts_ns > hdr.last_ts_ns {
				return 0
			}
			// Binary search first index with ts >= min_ts_ns.
			mut lo := 0
			mut hi := hdr.count
			for lo < hi {
				mid := lo + (hi - lo) / 2
				ts_mid := i64(read_u64_le(raw, gorilla_header_bytes + mid * 8))
				if ts_mid < min_ts_ns {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			rem := hdr.count - lo
			if rem == 0 {
				return 0
			}
			if out_ts.len < rem || out_vals.len < rem {
				return errors.new_literal(err_invalid_input, .invalid_input, 'destination slices too small for gorilla timestamp seek')
			}
			mut ts_off := gorilla_header_bytes + lo * 8
			mut val_off := gorilla_header_bytes + hdr.count * 8 + lo * 8
			for i := 0; i < rem; i++ {
				out_ts[i] = i64(read_u64_le(raw, ts_off))
				out_vals[i] = math.f64_from_bits(read_u64_le(raw, val_off))
				ts_off += 8
				val_off += 8
			}
			return rem
		}
		mut total_matches := 0
		for i := 0; i < hdr.count; i++ {
			t := i64(read_u64_le(raw, gorilla_header_bytes + i * 8))
			if t >= min_ts_ns {
				total_matches++
			}
		}
		if total_matches == 0 {
			return 0
		}
		if out_ts.len < total_matches || out_vals.len < total_matches {
			return errors.new_literal(err_invalid_input, .invalid_input, 'destination slices too small for gorilla timestamp seek')
		}
		mut matched := 0
		for i := 0; i < hdr.count; i++ {
			t := i64(read_u64_le(raw, gorilla_header_bytes + i * 8))
			if t >= min_ts_ns {
				out_ts[matched] = t
				out_vals[matched] = math.f64_from_bits(read_u64_le(raw, gorilla_header_bytes +
					hdr.count * 8 + i * 8))
				matched++
			}
		}
		return matched
	}

	count_matches := GorillaSegmentScan{
		min_ts_ns:  min_ts_ns
		count_only: true
	}
	write_matches := GorillaSegmentScan{
		min_ts_ns: min_ts_ns
	}
	mut empty_ts := []i64{}
	mut empty_vals := []f64{}
	if hdr.monotonic_ts {
		verify_gorilla_segments(raw, hdr)!
		if min_ts_ns > hdr.last_ts_ns {
			return 0
		}
		// Binary search the FIRST restart segment whose first_ts_ns >= min_ts_ns,
		// then step back by 1 segment (clamped to 0) so duplicate timestamps equal
		// to min_ts_ns at the tail of the preceding segment are never skipped.
		mut lo := 0
		mut hi := hdr.restart_count
		for lo < hi {
			mid := lo + (hi - lo) / 2
			seg_ts := i64(read_u64_le(raw, gorilla_header_bytes +
				mid * gorilla_restart_entry_bytes + 8))
			if seg_ts < min_ts_ns {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		start_seg := if lo > 0 { lo - 1 } else { 0 }
		first_matches := scan_gorilla_segment(raw, hdr, start_seg, count_matches, mut
			empty_ts, mut empty_vals, 0)!
		next_start := (start_seg + 1) * hdr.restart_interval
		rem_after_seg := if next_start < hdr.count { hdr.count - next_start } else { 0 }
		total_matches := first_matches + rem_after_seg
		if total_matches == 0 {
			return 0
		}
		if out_ts.len < total_matches || out_vals.len < total_matches {
			return errors.new_literal(err_invalid_input, .invalid_input, 'destination slices too small for gorilla timestamp seek')
		}
		mut written := scan_gorilla_segment(raw, hdr, start_seg, write_matches, mut out_ts, mut
			out_vals, 0)!
		for r := start_seg + 1; r < hdr.restart_count; r++ {
			w := decode_gorilla_segment(raw, hdr, r, 0, mut out_ts, mut out_vals, written)!
			written += w
		}
		return written
	}

	// Validate the full block and count matches before writing any output.
	mut total_matches := 0
	for r := 0; r < hdr.restart_count; r++ {
		total_matches += scan_gorilla_segment(raw, hdr, r, count_matches, mut empty_ts, mut
			empty_vals, 0)!
	}
	if total_matches == 0 {
		return 0
	}
	if out_ts.len < total_matches || out_vals.len < total_matches {
		return errors.new_literal(err_invalid_input, .invalid_input, 'destination slices too small for gorilla timestamp seek')
	}
	mut matched := 0
	for r := 0; r < hdr.restart_count; r++ {
		matched += scan_gorilla_segment(raw, hdr, r, write_matches, mut out_ts, mut out_vals,
			matched)!
	}
	return matched
}
