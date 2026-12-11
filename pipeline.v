module flow

import base.context as bctx
import base.errors
import base.resources
import memory

// BatchConfig configures a single-owner fixed-capacity Batch[T].
pub struct BatchConfig {
pub:
	capacity      int
	zero_on_clear bool
}

// validate verifies that BatchConfig has a positive capacity.
pub fn (c BatchConfig) validate() ! {
	if c.capacity <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'batch capacity must be positive')
	}
}

// Batch is a single-owner fixed-capacity typed batch over memory.Buffer[T].
// Call destroy() idempotently under -gc none.
pub struct Batch[T] {
mut:
	buf           memory.Buffer[T]
	count         int
	capacity      int
	seq_val       u64
	zero_on_clear bool
	initialized   bool
}

// new_batch constructs a Batch[T] from an explicit BatchConfig.
pub fn new_batch[T](cfg BatchConfig) !Batch[T] {
	cfg.validate()!
	buf := memory.buffer[T](cfg.capacity) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == memory.err_overflow {
			return errors.new_literal(err_overflow, .invalid_input, 'batch capacity overflow')
		}
		return errors.new_literal(err_invalid_config, .invalid_input, 'batch allocation failed')
	}
	return Batch[T]{
		buf:           buf
		count:         0
		capacity:      cfg.capacity
		seq_val:       0
		zero_on_clear: cfg.zero_on_clear
		initialized:   true
	}
}

// new_batch_with_budget constructs a Batch[T] reserving its backing buffer from budget.
pub fn new_batch_with_budget[T](cfg BatchConfig, mut budget resources.Budget) !Batch[T] {
	cfg.validate()!
	buf := memory.buffer_with_budget[T](cfg.capacity, mut budget) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == memory.err_overflow {
			return errors.new_literal(err_overflow, .invalid_input, 'batch capacity overflow')
		}
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'budget denied batch allocation')
	}
	return Batch[T]{
		buf:           buf
		count:         0
		capacity:      cfg.capacity
		seq_val:       0
		zero_on_clear: cfg.zero_on_clear
		initialized:   true
	}
}

// push appends item to b, failing atomically with err_full when full.
pub fn (mut b Batch[T]) push(item T) ! {
	if !b.initialized || !b.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if b.count >= b.capacity {
		return errors.new_literal(err_full, .limit_exceeded, 'batch is full')
	}
	b.buf.set(b.count, item)!
	b.count++
}

// try_push appends item to b without failing on full (returns false when full).
pub fn (mut b Batch[T]) try_push(item T) !bool {
	if !b.initialized || !b.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if b.count >= b.capacity {
		return false
	}
	b.buf.set(b.count, item)!
	b.count++
	return true
}

// at returns the element at index in b.
pub fn (b &Batch[T]) at(index int) !T {
	if !b.initialized || !b.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if index < 0 || index >= b.count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'batch index out of bounds')
	}
	return b.buf.at(index)!
}

// set overwrites the element at index in b.
pub fn (mut b Batch[T]) set(index int, item T) ! {
	if !b.initialized || !b.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if index < 0 || index >= b.count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'batch index out of bounds')
	}
	b.buf.set(index, item)!
}

// drop_front removes the first n items in-place with zero allocations,
// shifting the remaining suffix [n..len) to [0..len-n).
pub fn (mut b Batch[T]) drop_front(n int) ! {
	if !b.initialized || !b.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if n < 0 || n > b.count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'drop_front count out of bounds')
	}
	if n == 0 {
		return
	}
	rem := b.count - n
	for i in 0 .. rem {
		v := b.buf.at(n + i)!
		b.buf.set(i, v)!
	}
	if b.zero_on_clear {
		for i in rem .. b.count {
			b.buf.set(i, T{})!
		}
	}
	b.count = rem
}

// view returns a non-owning memory.View[T] over the active elements [0..len) of b.
pub fn (b &Batch[T]) view() !memory.View[T] {
	if !b.initialized || !b.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	return b.buf.view(0, b.count)
}

// copy_into copies all elements from b into dst without allocating, failing atomically
// with err_full if dst lacks remaining capacity.
pub fn (b &Batch[T]) copy_into(mut dst Batch[T]) !int {
	if !b.initialized || !b.buf.is_valid() || !dst.initialized || !dst.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if b.count > dst.capacity - dst.count {
		return errors.new_literal(err_full, .limit_exceeded, 'destination batch lacks capacity')
	}
	for i in 0 .. b.count {
		v := b.buf.at(i)!
		dst.buf.set(dst.count + i, v)!
	}
	dst.count += b.count
	return b.count
}

// seq returns the explicit sequence number of b.
pub fn (b &Batch[T]) seq() u64 {
	return if b.initialized { b.seq_val } else { 0 }
}

// set_seq updates the explicit sequence number of b.
pub fn (mut b Batch[T]) set_seq(seq u64) ! {
	if !b.initialized || !b.buf.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	b.seq_val = seq
}

// len returns the current number of items in b (0 if uninitialized).
pub fn (b &Batch[T]) len() int {
	return if b.initialized { b.count } else { 0 }
}

// cap returns the fixed capacity of b (0 if uninitialized).
pub fn (b &Batch[T]) cap() int {
	return if b.initialized { b.capacity } else { 0 }
}

// is_empty reports whether b has zero items (or is uninitialized).
pub fn (b &Batch[T]) is_empty() bool {
	return !b.initialized || b.count == 0
}

// is_full reports whether b is initialized and at capacity.
pub fn (b &Batch[T]) is_full() bool {
	return b.initialized && b.count >= b.capacity
}

// is_initialized reports whether b owns a valid backing buffer.
pub fn (b &Batch[T]) is_initialized() bool {
	return b.initialized && b.buf.is_valid()
}

// clear resets b's length to 0 while retaining capacity (zeroizing when zero_on_clear is true).
pub fn (mut b Batch[T]) clear() {
	if !b.initialized || !b.buf.is_valid() {
		return
	}
	if b.zero_on_clear {
		b.buf.zeroize() or { errors.destroy_error(err) }
	}
	b.count = 0
}

// destroy releases b's backing buffer idempotently under -gc none.
pub fn (mut b Batch[T]) destroy() {
	if b.initialized {
		b.buf.destroy()
	}
	b.count = 0
	b.capacity = 0
	b.seq_val = 0
	b.zero_on_clear = false
	b.initialized = false
}

pub type SourceFn[T] = fn (mut bctx.Context, voidptr) !(T, bool)

pub type StageFn[T] = fn (mut bctx.Context, T, voidptr) !(T, bool)

pub type BatchSinkFn[T] = fn (mut bctx.Context, &Batch[T], voidptr) !int

pub type ItemSinkFn[T] = fn (mut bctx.Context, T, voidptr) !

pub type DropFn[T] = fn (T, voidptr)

// SourceRef is a zero-boxing handle pairing a pull function with borrowed user_data.
pub struct SourceRef[T] {
	next_fn   SourceFn[T] = unsafe { nil }
	user_data voidptr     = unsafe { nil }
}

// new_source_ref constructs a SourceRef[T], rejecting a nil function pointer.
pub fn new_source_ref[T](next_fn SourceFn[T], user_data voidptr) !SourceRef[T] {
	if next_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'source function must not be nil')
	}
	return SourceRef[T]{
		next_fn:   next_fn
		user_data: user_data
	}
}

// next pulls the next item from s, returning (T{}, false) at clean EOF.
pub fn (s SourceRef[T]) next(mut ctx bctx.Context) !(T, bool) {
	if s.next_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized source ref')
	}
	check_ctx_ready(&ctx)!
	return s.next_fn(mut ctx, s.user_data)
}

// StageRef is a zero-boxing filter/map stage handle pairing StageFn with borrowed user_data.
pub struct StageRef[T] {
	stage_fn  StageFn[T] = unsafe { nil }
	user_data voidptr    = unsafe { nil }
}

// new_stage_ref constructs a StageRef[T], rejecting a nil function pointer.
pub fn new_stage_ref[T](stage_fn StageFn[T], user_data voidptr) !StageRef[T] {
	if stage_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'stage function must not be nil')
	}
	return StageRef[T]{
		stage_fn:  stage_fn
		user_data: user_data
	}
}

// process transforms or filters item via s, returning (out, true) to keep or (_, false) to drop.
pub fn (s StageRef[T]) process(mut ctx bctx.Context, item T) !(T, bool) {
	if s.stage_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stage ref')
	}
	check_ctx_ready(&ctx)!
	return s.stage_fn(mut ctx, item, s.user_data)
}

// BatchSinkRef is a zero-boxing batch sink handle supporting prefix-acknowledgement writes.
pub struct BatchSinkRef[T] {
	write_fn  BatchSinkFn[T] = unsafe { nil }
	user_data voidptr        = unsafe { nil }
}

// new_batch_sink_ref constructs a BatchSinkRef[T], rejecting a nil function pointer.
pub fn new_batch_sink_ref[T](write_fn BatchSinkFn[T], user_data voidptr) !BatchSinkRef[T] {
	if write_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'batch sink function must not be nil')
	}
	return BatchSinkRef[T]{
		write_fn:  write_fn
		user_data: user_data
	}
}

// write writes a non-empty prefix of batch to the sink and returns the item count acknowledged.
pub fn (s BatchSinkRef[T]) write(mut ctx bctx.Context, batch &Batch[T]) !int {
	if s.write_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch sink ref')
	}
	check_ctx_ready(&ctx)!
	if !batch.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	return s.write_fn(mut ctx, batch, s.user_data)
}

// ItemSinkRef is a zero-boxing single-item sink handle.
pub struct ItemSinkRef[T] {
	send_fn   ItemSinkFn[T] = unsafe { nil }
	user_data voidptr       = unsafe { nil }
}

// new_item_sink_ref constructs an ItemSinkRef[T], rejecting a nil function pointer.
pub fn new_item_sink_ref[T](send_fn ItemSinkFn[T], user_data voidptr) !ItemSinkRef[T] {
	if send_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'item sink function must not be nil')
	}
	return ItemSinkRef[T]{
		send_fn:   send_fn
		user_data: user_data
	}
}

// send delivers item to the sink.
pub fn (s ItemSinkRef[T]) send(mut ctx bctx.Context, item T) ! {
	if s.send_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized item sink ref')
	}
	check_ctx_ready(&ctx)!
	s.send_fn(mut ctx, item, s.user_data)!
}

// SliceSource adapts a caller-owned []T slice into a SourceRef[T].
// Both the SliceSource struct address and the backing slice must outlive the SourceRef[T].
pub struct SliceSource[T] {
mut:
	items        []T
	pos          int
	start_offset u64
	initialized  bool
}

// new_slice_source constructs a SliceSource[T] starting at start_offset.
pub fn new_slice_source[T](items []T, start_offset u64) !SliceSource[T] {
	if start_offset > max_u64 - u64(items.len) {
		return errors.new_literal(err_overflow, .invalid_input, 'slice source offset overflow')
	}
	return SliceSource[T]{
		items:        items
		pos:          0
		start_offset: start_offset
		initialized:  true
	}
}

fn slice_source_next[T](mut ctx bctx.Context, user_data voidptr) !(T, bool) {
	check_ctx_ready(&ctx)!
	if user_data == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized slice source')
	}
	mut s := unsafe { &SliceSource[T](user_data) }
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized slice source')
	}
	if s.pos >= s.items.len {
		return T{}, false
	}
	item := s.items[s.pos]
	s.pos++
	return item, true
}

// as_source_ref returns a SourceRef[T] borrowing s.
pub fn (mut s SliceSource[T]) as_source_ref() SourceRef[T] {
	return SourceRef[T]{
		next_fn:   slice_source_next[T]
		user_data: voidptr(s)
	}
}

// offset returns the current logical source offset (start_offset + items consumed).
pub fn (s &SliceSource[T]) offset() u64 {
	if !s.initialized {
		return 0
	}
	return s.start_offset + u64(s.pos)
}

// remaining returns the number of unconsumed items in s.
pub fn (s &SliceSource[T]) remaining() int {
	if !s.initialized || s.pos >= s.items.len {
		return 0
	}
	return s.items.len - s.pos
}

// PipelineConfig configures run_batch_pipeline.
pub struct PipelineConfig[T] {
pub:
	max_items      resources.Limit
	drop_fn        DropFn[T] = unsafe { nil }
	drop_user_data voidptr
}

// PipelineReport summarizes items read, filtered, emitted, written, and batches flushed.
pub struct PipelineReport {
pub:
	items_read      u64
	items_filtered  u64
	items_emitted   u64
	items_written   u64
	batches_flushed u64
	reached_eof     bool
}

// PumpConfig configures pump_to_channel.
pub struct PumpConfig[T] {
pub:
	max_items      resources.Limit
	close_on_eof   bool
	drop_fn        DropFn[T] = unsafe { nil }
	drop_user_data voidptr
}

// PumpReport summarizes items read, filtered, sent, and dropped by policy.
pub struct PumpReport {
pub:
	items_read     u64
	items_filtered u64
	items_sent     u64
	dropped_newest u64
	dropped_oldest u64
	reached_eof    bool
}

// DrainConfig configures drain_channel_to_sink.
pub struct DrainConfig {
pub:
	max_batches resources.Limit
}

// DrainReport summarizes items received, written, and batches flushed.
pub struct DrainReport {
pub:
	items_received  u64
	items_written   u64
	batches_flushed u64
	reached_eof     bool
}

fn invoke_drop[T](drop_fn DropFn[T], item T, user_data voidptr) {
	if drop_fn != unsafe { nil } {
		drop_fn(item, user_data)
	}
}

fn flush_batch_to_sink[T](mut ctx bctx.Context, mut batch Batch[T], sink BatchSinkRef[T]) !(u64, u64) {
	if batch.is_empty() {
		return u64(0), u64(0)
	}
	if batch.seq() == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'batch sequence overflow')
	}
	mut written_total := u64(0)
	for !batch.is_empty() {
		check_ctx_ready(&ctx)!
		wrote := sink.write(mut ctx, &batch)!
		if wrote <= 0 || wrote > batch.len() {
			return errors.new_literal(err_zero_progress, .unavailable, 'sink returned invalid write count')
		}
		batch.drop_front(wrote)!
		written_total += u64(wrote)
	}
	batch.set_seq(batch.seq() + 1)!
	return written_total, u64(1)
}

// run_batch_pipeline executes a single-threaded fused pull/stage/batch/sink pipeline.
pub fn run_batch_pipeline[T](mut ctx bctx.Context, src SourceRef[T], stages []StageRef[T], mut batch Batch[T], sink BatchSinkRef[T], cfg PipelineConfig[T]) !PipelineReport {
	check_ctx_ready(&ctx)!
	if src.next_fn == unsafe { nil } || sink.write_fn == unsafe { nil } || !batch.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pipeline component')
	}
	for st in stages {
		if st.stage_fn == unsafe { nil } {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stage ref')
		}
	}
	cfg.max_items.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid pipeline max_items limit')
	}

	finite := cfg.max_items.kind() == .finite
	max_items := cfg.max_items.value()
	mut items_read := u64(0)
	mut items_filtered := u64(0)
	mut items_emitted := u64(0)
	mut items_written := u64(0)
	mut batches_flushed := u64(0)
	mut reached_eof := false

	if !batch.is_empty() {
		w, f := flush_batch_to_sink(mut ctx, mut batch, sink)!
		items_written += w
		batches_flushed += f
	}

	for {
		if finite && items_read >= max_items {
			break
		}
		check_ctx_ready(&ctx)!
		raw_item, has_more := src.next(mut ctx)!
		if !has_more {
			reached_eof = true
			break
		}
		items_read++

		mut cur := raw_item
		mut keep := true
		for st in stages {
			next_val, pass := st.process(mut ctx, cur) or {
				invoke_drop(cfg.drop_fn, cur, cfg.drop_user_data)
				return err
			}
			if !pass {
				invoke_drop(cfg.drop_fn, cur, cfg.drop_user_data)
				keep = false
				break
			}
			cur = next_val
		}
		if !keep {
			items_filtered++
			continue
		}
		items_emitted++
		batch.push(cur) or {
			invoke_drop(cfg.drop_fn, cur, cfg.drop_user_data)
			return err
		}
		if batch.is_full() {
			w, f := flush_batch_to_sink(mut ctx, mut batch, sink)!
			items_written += w
			batches_flushed += f
		}
	}

	if !batch.is_empty() {
		w, f := flush_batch_to_sink(mut ctx, mut batch, sink)!
		items_written += w
		batches_flushed += f
	}

	return PipelineReport{
		items_read:      items_read
		items_filtered:  items_filtered
		items_emitted:   items_emitted
		items_written:   items_written
		batches_flushed: batches_flushed
		reached_eof:     reached_eof
	}
}

// pump_to_channel pulls items through stages and sends them into ch.
pub fn pump_to_channel[T](mut ctx bctx.Context, src SourceRef[T], stages []StageRef[T], mut ch Channel[T], cfg PumpConfig[T]) !PumpReport {
	check_ctx_ready(&ctx)!
	if src.next_fn == unsafe { nil } || ch.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pump component')
	}
	for st in stages {
		if st.stage_fn == unsafe { nil } {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized stage ref')
		}
	}
	cfg.max_items.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid pump max_items limit')
	}

	finite := cfg.max_items.kind() == .finite
	max_items := cfg.max_items.value()
	mut items_read := u64(0)
	mut items_filtered := u64(0)
	mut items_sent := u64(0)
	mut dropped_newest := u64(0)
	mut dropped_oldest := u64(0)
	mut reached_eof := false

	for {
		if finite && items_read >= max_items {
			break
		}
		check_ctx_ready(&ctx)!
		raw_item, has_more := src.next(mut ctx)!
		if !has_more {
			reached_eof = true
			break
		}
		items_read++

		mut cur := raw_item
		mut keep := true
		for st in stages {
			next_val, pass := st.process(mut ctx, cur) or {
				invoke_drop(cfg.drop_fn, cur, cfg.drop_user_data)
				return err
			}
			if !pass {
				invoke_drop(cfg.drop_fn, cur, cfg.drop_user_data)
				keep = false
				break
			}
			cur = next_val
		}
		if !keep {
			items_filtered++
			continue
		}
		res := ch.send(mut ctx, cur) or {
			invoke_drop(cfg.drop_fn, cur, cfg.drop_user_data)
			return err
		}
		match res.status {
			.accepted {
				items_sent++
			}
			.dropped_newest {
				dropped_newest++
				invoke_drop(cfg.drop_fn, cur, cfg.drop_user_data)
			}
			.dropped_oldest {
				items_sent++
				dropped_oldest++
				if res.has_evicted {
					invoke_drop(cfg.drop_fn, res.evicted, cfg.drop_user_data)
				}
			}
			.unset {}
		}
	}

	if reached_eof && cfg.close_on_eof {
		ch.close()
	}

	return PumpReport{
		items_read:     items_read
		items_filtered: items_filtered
		items_sent:     items_sent
		dropped_newest: dropped_newest
		dropped_oldest: dropped_oldest
		reached_eof:    reached_eof
	}
}

// drain_channel_to_sink receives items from ch into batch and flushes to sink.
pub fn drain_channel_to_sink[T](mut ctx bctx.Context, mut ch Channel[T], mut batch Batch[T], sink BatchSinkRef[T], cfg DrainConfig) !DrainReport {
	check_ctx_ready(&ctx)!
	if ch.state == unsafe { nil } || sink.write_fn == unsafe { nil } || !batch.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drain component')
	}
	cfg.max_batches.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid drain max_batches limit')
	}

	finite := cfg.max_batches.kind() == .finite
	max_batches := cfg.max_batches.value()
	mut items_received := u64(0)
	mut items_written := u64(0)
	mut batches_flushed := u64(0)
	mut reached_eof := false

	if !batch.is_empty() {
		if finite && batches_flushed >= max_batches {
			return DrainReport{
				items_received:  items_received
				items_written:   items_written
				batches_flushed: batches_flushed
				reached_eof:     reached_eof
			}
		}
		w, f := flush_batch_to_sink(mut ctx, mut batch, sink)!
		items_written += w
		batches_flushed += f
	}

	for {
		if finite && batches_flushed >= max_batches {
			break
		}
		check_ctx_ready(&ctx)!
		item, has_more := ch.recv(mut ctx)!
		if !has_more {
			reached_eof = true
			break
		}
		items_received++
		batch.push(item)!
		if batch.is_full() {
			w, f := flush_batch_to_sink(mut ctx, mut batch, sink)!
			items_written += w
			batches_flushed += f
		}
	}

	if !batch.is_empty() && !(finite && batches_flushed >= max_batches) {
		w, f := flush_batch_to_sink(mut ctx, mut batch, sink)!
		items_written += w
		batches_flushed += f
	}

	return DrainReport{
		items_received:  items_received
		items_written:   items_written
		batches_flushed: batches_flushed
		reached_eof:     reached_eof
	}
}
