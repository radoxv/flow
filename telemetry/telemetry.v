// Module telemetry provides zero-heap dimensional measurement values (Sample),
// columnar unit-normalized bounded batches (SampleBatch), zero-boxing sensor pull
// adapters (SensorRef / SliceSensor), CRC32C-framed storage.journal offline spools
// (TelemetrySpool / SpoolCursor), and composite-keyed TelemetryWindow aggregation.
module telemetry

import base.clock
import base.context as bctx
import base.errors
import flow
import flow.window
import kernels.units
import math
import memory

// On-disk binary format constants for TSMP sample records and TSPM metadata snapshots.
pub const spool_sample_magic = [u8(`T`), `S`, `M`, `P`]!
pub const spool_meta_magic = [u8(`T`), `S`, `P`, `M`]!
pub const spool_format_version = u16(1)
pub const spool_sample_bytes = 80
pub const spool_meta_bytes = 72

// Local stable error codes for module flow.telemetry (50200..50299).
pub const err_invalid_config = 50201
pub const err_uninitialized = 50202
pub const err_closed = 50203
pub const err_invalid_sample = 50204
pub const err_dimension_mismatch = 50205
pub const err_full = 50206
pub const err_limit_exceeded = 50207
pub const err_canceled = 50208
pub const err_deadline_exceeded = 50209
pub const err_invalid_context = 50210
pub const err_corrupt_spool = 50211
pub const err_io_failed = 50212
pub const err_overflow = 50213
pub const err_late_sample = 50214
pub const err_invalid_input = 50215
pub const err_cursor_invalidated = 50216
pub const err_watermark_regression = 50217

// SampleQuality classifies measurement validity. Zero value .unset fails closed.
pub enum SampleQuality {
	unset
	good
	uncertain
	bad
}

// QualityPolicy controls which SampleQuality values are admitted. Zero value .unset fails closed.
pub enum QualityPolicy {
	unset
	accept_all
	good_and_uncertain
	good_only
}

// LossPolicy controls TelemetrySpool behavior when retained == max_samples. Zero value .unset fails closed.
pub enum LossPolicy {
	unset
	fail_fast
	drop_newest
	drop_oldest
}

// SamplePushStatus reports the outcome of SampleBatch.push.
pub enum SamplePushStatus {
	unset
	accepted
	filtered_quality
}

// SpoolAppendStatus reports the outcome of TelemetrySpool.append.
pub enum SpoolAppendStatus {
	unset
	appended
	dropped_newest
	dropped_oldest
	filtered_quality
}

// TelemetryAcceptStatus reports the outcome of TelemetryWindow.accept_sample.
pub enum TelemetryAcceptStatus {
	unset
	accepted
	filtered_quality
	late_dropped
	late_side_output
}

fn quality_admitted(policy QualityPolicy, q SampleQuality) bool {
	return match policy {
		.accept_all { q == .good || q == .uncertain || q == .bad }
		.good_and_uncertain { q == .good || q == .uncertain }
		.good_only { q == .good }
		.unset { false }
	}
}

fn map_ctx_err_code(code int) IError {
	if code == bctx.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'telemetry operation canceled')
	}
	if code == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'telemetry operation deadline exceeded')
	}
	return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
}

fn check_ctx_ready(ctx &bctx.Context) ! {
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_ctx_err_code(code)
	}
}

fn telemetry_flow_version() string {
	return flow.version
}

// Sample is a zero-heap dimensional measurement value safe for flow.Channel[Sample] under -gc none.
pub struct Sample {
pub:
	sensor_id  u64
	channel_id u32
	seq        u64
	ts         clock.Timestamp
	quantity   units.Quantity
	quality    SampleQuality
}

// new_sample constructs and validates a Sample.
pub fn new_sample(sensor_id u64, channel_id u32, seq u64, ts clock.Timestamp, quantity units.Quantity, quality SampleQuality) !Sample {
	s := Sample{
		sensor_id:  sensor_id
		channel_id: channel_id
		seq:        seq
		ts:         ts
		quantity:   quantity
		quality:    quality
	}
	s.validate()!
	return s
}

// validate verifies non-zero sensor_id, valid Timestamp within i64 ns, finite Quantity, and non-unset quality.
pub fn (s Sample) validate() ! {
	if s.sensor_id == 0 {
		return errors.new_literal(err_invalid_sample, .invalid_input, 'sample sensor_id must be non-zero')
	}
	if !s.ts.is_valid() {
		return errors.new_literal(err_invalid_sample, .invalid_input, 'sample timestamp is invalid')
	}
	_ = s.timestamp_ns()!
	if !s.quantity.is_valid() || !math.is_finite(s.quantity.value()) {
		return errors.new_literal(err_invalid_sample, .invalid_input, 'sample quantity is invalid or non-finite')
	}
	if s.quality == .unset {
		return errors.new_literal(err_invalid_sample, .invalid_input, 'sample quality must not be unset')
	}
}

// convert validates s and converts its quantity into target Unit.
pub fn (s Sample) convert(target units.Unit) !Sample {
	s.validate()!
	if !target.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'target unit is invalid')
	}
	su := s.quantity.unit()
	if su.dimension().equals(target.dimension())
		&& math.f64_bits(su.scale()) == math.f64_bits(target.scale())
		&& math.f64_bits(su.offset()) == math.f64_bits(target.offset()) {
		return s
	}
	conv_q := s.quantity.convert(target) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == units.err_dimension_mismatch {
			return errors.new_literal(err_dimension_mismatch, .invalid_input, 'sample dimension mismatch')
		}
		if code == units.err_nan_or_inf {
			return errors.new_literal(err_overflow, .invalid_input, 'unit conversion overflow')
		}
		return errors.new_literal(err_invalid_input, .invalid_input, 'unit conversion failed')
	}
	return Sample{
		sensor_id:  s.sensor_id
		channel_id: s.channel_id
		seq:        s.seq
		ts:         s.ts
		quantity:   conv_q
		quality:    s.quality
	}
}

// timestamp_ns converts s.ts to UTC epoch nanoseconds, failing with err_invalid_sample or err_overflow.
pub fn (s Sample) timestamp_ns() !i64 {
	if !s.ts.is_valid() {
		return errors.new_literal(err_invalid_sample, .invalid_input, 'sample timestamp is invalid')
	}
	ns := window.timestamp_to_ns(s.ts) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == window.err_overflow {
			return errors.new_literal(err_overflow, .invalid_input, 'sample timestamp overflows i64 nanoseconds')
		}
		return errors.new_literal(err_invalid_sample, .invalid_input, 'sample timestamp is invalid')
	}
	return ns
}

// SampleBatchConfig configures a columnar bounded SampleBatch.
pub struct SampleBatchConfig {
pub:
	capacity       int
	canonical_unit units.Unit
	quality_policy QualityPolicy
	zero_on_clear  bool
}

// validate checks SampleBatchConfig invariants.
pub fn (c SampleBatchConfig) validate() ! {
	if c.capacity <= 0 || !c.canonical_unit.is_valid() || c.quality_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid sample batch configuration')
	}
}

fn map_mem_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == memory.err_out_of_bounds {
		return errors.new_literal(err_invalid_input, .invalid_input, 'memory index out of bounds')
	}
	if code == memory.err_overflow || code == memory.err_limit_exceeded {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'memory limit exceeded')
	}
	return errors.new_literal(err_invalid_input, .invalid_input, 'memory operation failed')
}

// SampleBatch is a fixed-capacity SoA columnar container normalizing admitted samples
// into canonical_unit. Single owner; call destroy() idempotently under -gc none.
pub struct SampleBatch {
	cfg SampleBatchConfig
mut:
	count            int
	filtered_quality u64
	sensor_ids       memory.Buffer[u64]
	channel_ids      memory.Buffer[u32]
	seqs             memory.Buffer[u64]
	timestamps_ns    memory.Buffer[i64]
	values           memory.Buffer[f64]
	qualities        memory.Buffer[SampleQuality]
	initialized      bool
}

// new_sample_batch allocates a columnar SampleBatch of cfg.capacity.
pub fn new_sample_batch(cfg SampleBatchConfig) !SampleBatch {
	cfg.validate()!
	mut sensor_ids := memory.buffer[u64](cfg.capacity) or { return map_mem_err(err) }
	mut channel_ids := memory.Buffer[u32]{}
	mut seqs := memory.Buffer[u64]{}
	mut timestamps_ns := memory.Buffer[i64]{}
	mut values := memory.Buffer[f64]{}
	mut qualities := memory.Buffer[SampleQuality]{}
	mut ok := false
	defer {
		if !ok {
			sensor_ids.destroy()
			channel_ids.destroy()
			seqs.destroy()
			timestamps_ns.destroy()
			values.destroy()
			qualities.destroy()
		}
	}
	channel_ids = memory.buffer[u32](cfg.capacity) or { return map_mem_err(err) }
	seqs = memory.buffer[u64](cfg.capacity) or { return map_mem_err(err) }
	timestamps_ns = memory.buffer[i64](cfg.capacity) or { return map_mem_err(err) }
	values = memory.buffer[f64](cfg.capacity) or { return map_mem_err(err) }
	qualities = memory.buffer[SampleQuality](cfg.capacity) or { return map_mem_err(err) }
	ok = true
	return SampleBatch{
		cfg:           cfg
		sensor_ids:    sensor_ids
		channel_ids:   channel_ids
		seqs:          seqs
		timestamps_ns: timestamps_ns
		values:        values
		qualities:     qualities
		initialized:   true
	}
}

// batch_from_samples constructs a SampleBatch and pushes every sample in order.
pub fn batch_from_samples(samples []Sample, cfg SampleBatchConfig) !SampleBatch {
	mut b := new_sample_batch(cfg)!
	mut ok := false
	defer {
		if !ok {
			b.destroy()
		}
	}
	for s in samples {
		_ = b.push(s)!
	}
	ok = true
	return b
}

// push validates, normalizes into canonical_unit, filters by quality_policy, and appends s.
pub fn (mut b SampleBatch) push(s Sample) !SamplePushStatus {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sample batch uninitialized')
	}
	norm := s.convert(b.cfg.canonical_unit)!
	ts_ns := norm.timestamp_ns()!
	if !quality_admitted(b.cfg.quality_policy, norm.quality) {
		b.filtered_quality++
		return .filtered_quality
	}
	if b.count >= b.cfg.capacity {
		return errors.new_literal(err_full, .limit_exceeded, 'sample batch is full')
	}
	idx := b.count
	b.sensor_ids.set(idx, norm.sensor_id) or { return map_mem_err(err) }
	b.channel_ids.set(idx, norm.channel_id) or { return map_mem_err(err) }
	b.seqs.set(idx, norm.seq) or { return map_mem_err(err) }
	b.timestamps_ns.set(idx, ts_ns) or { return map_mem_err(err) }
	b.values.set(idx, norm.quantity.value()) or { return map_mem_err(err) }
	b.qualities.set(idx, norm.quality) or { return map_mem_err(err) }
	b.count++
	return .accepted
}

// at reconstructs the normalized Sample at index.
pub fn (b &SampleBatch) at(index int) !Sample {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sample batch uninitialized')
	}
	if index < 0 || index >= b.count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'sample batch index out of bounds')
	}
	sid := b.sensor_ids.at(index) or { return map_mem_err(err) }
	cid := b.channel_ids.at(index) or { return map_mem_err(err) }
	seq := b.seqs.at(index) or { return map_mem_err(err) }
	ts_ns := b.timestamps_ns.at(index) or { return map_mem_err(err) }
	val := b.values.at(index) or { return map_mem_err(err) }
	qual := b.qualities.at(index) or { return map_mem_err(err) }
	ts := window.ns_to_timestamp(ts_ns, .manual) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_sample, .invalid_input, 'invalid stored timestamp')
	}
	q := units.new_quantity(val, b.cfg.canonical_unit) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_sample, .invalid_input, 'invalid stored quantity')
	}
	return Sample{
		sensor_id:  sid
		channel_id: cid
		seq:        seq
		ts:         ts
		quantity:   q
		quality:    qual
	}
}

// len returns the number of admitted samples in b.
pub fn (b &SampleBatch) len() int {
	return if b.initialized { b.count } else { 0 }
}

// cap returns the fixed capacity of b.
pub fn (b &SampleBatch) cap() int {
	return if b.initialized { b.cfg.capacity } else { 0 }
}

// unit returns the canonical Unit of b.
pub fn (b &SampleBatch) unit() units.Unit {
	return if b.initialized { b.cfg.canonical_unit } else { units.Unit{} }
}

// is_empty reports whether b contains 0 samples.
pub fn (b &SampleBatch) is_empty() bool {
	return !b.initialized || b.count == 0
}

// is_full reports whether b has reached capacity.
pub fn (b &SampleBatch) is_full() bool {
	return b.initialized && b.count >= b.cfg.capacity
}

// filtered_quality_count returns cumulative samples filtered by QualityPolicy.
pub fn (b &SampleBatch) filtered_quality_count() u64 {
	return if b.initialized { b.filtered_quality } else { 0 }
}

// values_view returns a non-owning view of normalized scalar values in [0, len()).
pub fn (b &SampleBatch) values_view() !memory.View[f64] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sample batch uninitialized')
	}
	return b.values.view(0, b.count) or { return map_mem_err(err) }
}

// timestamps_ns_view returns a non-owning view of UTC nanosecond timestamps in [0, len()).
pub fn (b &SampleBatch) timestamps_ns_view() !memory.View[i64] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sample batch uninitialized')
	}
	return b.timestamps_ns.view(0, b.count) or { return map_mem_err(err) }
}

// sensor_ids_view returns a non-owning view of sensor IDs in [0, len()).
pub fn (b &SampleBatch) sensor_ids_view() !memory.View[u64] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sample batch uninitialized')
	}
	return b.sensor_ids.view(0, b.count) or { return map_mem_err(err) }
}

// qualities_view returns a non-owning view of sample qualities in [0, len()).
pub fn (b &SampleBatch) qualities_view() !memory.View[SampleQuality] {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sample batch uninitialized')
	}
	return b.qualities.view(0, b.count) or { return map_mem_err(err) }
}

// clear resets len() to 0, zeroizing backing columns when zero_on_clear is enabled.
pub fn (mut b SampleBatch) clear() {
	if !b.initialized {
		return
	}
	b.count = 0
	if b.cfg.zero_on_clear {
		b.sensor_ids.zeroize() or { errors.destroy_error(err) }
		b.channel_ids.zeroize() or { errors.destroy_error(err) }
		b.seqs.zeroize() or { errors.destroy_error(err) }
		b.timestamps_ns.zeroize() or { errors.destroy_error(err) }
		b.values.zeroize() or { errors.destroy_error(err) }
		b.qualities.zeroize() or { errors.destroy_error(err) }
	}
}

// destroy releases all column buffers idempotently under -gc none.
pub fn (mut b SampleBatch) destroy() {
	if !b.initialized {
		return
	}
	b.initialized = false
	b.count = 0
	b.sensor_ids.destroy()
	b.channel_ids.destroy()
	b.seqs.destroy()
	b.timestamps_ns.destroy()
	b.values.destroy()
	b.qualities.destroy()
}

// SensorReadFn pulls one Sample from a sensor adapter; (Sample{}, false) signals clean EOF.
pub type SensorReadFn = fn (mut bctx.Context, voidptr) !(Sample, bool)

// SensorRef is a zero-boxing sensor reader handle; backing user_data must outlive the handle.
pub struct SensorRef {
	read_fn     SensorReadFn = unsafe { nil }
	user_data   voidptr      = unsafe { nil }
	initialized bool
}

// new_sensor_ref constructs a validated SensorRef.
pub fn new_sensor_ref(read_fn SensorReadFn, user_data voidptr) !SensorRef {
	if read_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil sensor read function')
	}
	return SensorRef{
		read_fn:     read_fn
		user_data:   user_data
		initialized: true
	}
}

fn map_sensor_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == bctx.err_canceled || code == err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'sensor read canceled')
	}
	if code == bctx.err_deadline_exceeded || code == err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'sensor read deadline exceeded')
	}
	if code == err_invalid_context {
		return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
	}
	if code == err_invalid_sample {
		return errors.new_literal(err_invalid_sample, .invalid_input, 'invalid sensor sample')
	}
	if code == err_overflow {
		return errors.new_literal(err_overflow, .invalid_input, 'sensor sample timestamp overflow')
	}
	return errors.new_literal(err_io_failed, .unavailable, 'sensor read failed')
}

// read checks ctx before and after invoking read_fn and validates any returned Sample.
pub fn (s SensorRef) read(mut ctx bctx.Context) !(Sample, bool) {
	if !s.initialized || s.read_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sensor ref uninitialized')
	}
	check_ctx_ready(ctx)!
	sample, has_more := s.read_fn(mut ctx, s.user_data) or { return map_sensor_err(err) }
	check_ctx_ready(ctx)!
	if !has_more {
		return Sample{}, false
	}
	sample.validate()!
	return sample, true
}

// SensorReadReport summarizes a read_into_batch call.
pub struct SensorReadReport {
pub:
	read_count             int
	accepted_count         int
	filtered_quality_count int
	reached_eof            bool
}

fn push_into_batch(mut dst SampleBatch, s Sample) !SamplePushStatus {
	return dst.push(s)
}

// read_into_batch reads up to max_reads samples into dst, preflighting !dst.is_full() before
// each sensor read so a full batch never pulls and loses a sample.
pub fn (s SensorRef) read_into_batch(mut ctx bctx.Context, mut dst SampleBatch, max_reads int) !SensorReadReport {
	if !s.initialized || s.read_fn == unsafe { nil } || !dst.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'sensor ref or batch uninitialized')
	}
	if max_reads <= 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'max_reads must be positive')
	}
	check_ctx_ready(ctx)!
	mut read_count := 0
	mut accepted_count := 0
	mut filtered_count := 0
	mut reached_eof := false
	for i := 0; i < max_reads; i++ {
		if dst.is_full() {
			break
		}
		sample, has_more := s.read(mut ctx)!
		if !has_more {
			reached_eof = true
			break
		}
		read_count++
		st := push_into_batch(mut dst, sample)!
		if st == .accepted {
			accepted_count++
		} else if st == .filtered_quality {
			filtered_count++
		}
	}
	return SensorReadReport{
		read_count:             read_count
		accepted_count:         accepted_count
		filtered_quality_count: filtered_count
		reached_eof:            reached_eof
	}
}

// SliceSensor adapts a slice of Samples into a SensorRef without heap allocation.
// Backing slice and SliceSensor address must remain live while SensorRef is used.
pub struct SliceSensor {
	samples []Sample
mut:
	pos int
}

// new_slice_sensor constructs a SliceSensor borrowing samples.
pub fn new_slice_sensor(samples []Sample) SliceSensor {
	return SliceSensor{
		samples: samples
		pos:     0
	}
}

fn slice_sensor_read(mut ctx bctx.Context, user_data voidptr) !(Sample, bool) {
	check_ctx_ready(ctx)!
	if user_data == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'nil slice sensor')
	}
	mut ss := unsafe { &SliceSensor(user_data) }
	if ss.pos >= ss.samples.len {
		return Sample{}, false
	}
	s := ss.samples[ss.pos]
	ss.pos++
	return s, true
}

// as_sensor_ref returns a SensorRef borrowing s.
pub fn (mut s SliceSensor) as_sensor_ref() SensorRef {
	return SensorRef{
		read_fn:     slice_sensor_read
		user_data:   voidptr(s)
		initialized: true
	}
}

// remaining returns the number of unread samples left in s.
pub fn (s &SliceSensor) remaining() int {
	if s.pos >= s.samples.len {
		return 0
	}
	return s.samples.len - s.pos
}
