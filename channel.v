module flow

import base.context as bctx
import base.errors
import collections.queue
import sync
import time

// BackpressurePolicy selects how Channel[T].send behaves when the channel is full.
// Zero value .unset fails closed in ChannelConfig.validate().
pub enum BackpressurePolicy {
	unset
	block
	drop_newest
	drop_oldest
	fail_fast
}

// SendStatus describes the outcome of Channel[T].send.
pub enum SendStatus {
	unset
	accepted
	dropped_newest
	dropped_oldest
}

// TryRecvStatus describes the outcome of Channel[T].try_recv.
pub enum TryRecvStatus {
	unset
	item
	empty
	closed
}

// ChannelConfig configures a bounded concurrent Channel[T].
pub struct ChannelConfig {
pub:
	capacity      int
	backpressure  BackpressurePolicy
	zero_on_clear bool
}

// validate verifies that ChannelConfig has a positive capacity and explicit policy.
pub fn (c ChannelConfig) validate() ! {
	if c.backpressure == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'channel backpressure policy must not be unset')
	}
	if c.capacity <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'channel capacity must be positive')
	}
}

// SendResult reports the outcome of Channel[T].send, returning any evicted oldest element
// under .drop_oldest so heap-owning callers can destroy or recycle it with zero leaks.
pub struct SendResult[T] {
pub:
	status      SendStatus
	has_evicted bool
	evicted     T
}

// TryRecvResult reports the outcome of Channel[T].try_recv.
pub struct TryRecvResult[T] {
pub:
	status TryRecvStatus
	value  T
}

// ChannelStats captures exact conservation and diagnostic counters for Channel[T].
pub struct ChannelStats {
pub:
	offered        u64
	enqueued       u64
	dequeued       u64
	dropped_newest u64
	dropped_oldest u64
	rejected_full  u64
	canceled_sends u64
	closed_sends   u64
	blocked_sends  u64
	high_water     int
	current_len    int
	capacity       int
	closed         bool
}

struct ChannelWaiter {
mut:
	sem    &sync.Semaphore = unsafe { nil }
	linked bool
	prev   &ChannelWaiter = unsafe { nil }
	next   &ChannelWaiter = unsafe { nil }
}

fn channel_cancel_wake_cb(_ int, user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut w := unsafe { &ChannelWaiter(user_data) }
	if w.sem != unsafe { nil } {
		w.sem.post()
	}
}

fn append_push_waiter[T](mut st ChannelState[T], w_in &ChannelWaiter) {
	mut w := unsafe { &ChannelWaiter(w_in) }
	w.prev = st.push_tail
	w.next = unsafe { nil }
	w.linked = true
	if st.push_tail != unsafe { nil } {
		st.push_tail.next = w
	} else {
		st.push_head = w
	}
	st.push_tail = w
}

fn append_pop_waiter[T](mut st ChannelState[T], w_in &ChannelWaiter) {
	mut w := unsafe { &ChannelWaiter(w_in) }
	w.prev = st.pop_tail
	w.next = unsafe { nil }
	w.linked = true
	if st.pop_tail != unsafe { nil } {
		st.pop_tail.next = w
	} else {
		st.pop_head = w
	}
	st.pop_tail = w
}

fn unlink_push_waiter[T](mut st ChannelState[T], w_in &ChannelWaiter) {
	mut w := unsafe { &ChannelWaiter(w_in) }
	if !w.linked {
		return
	}
	if w.prev != unsafe { nil } {
		w.prev.next = w.next
	} else {
		st.push_head = w.next
	}
	if w.next != unsafe { nil } {
		w.next.prev = w.prev
	} else {
		st.push_tail = w.prev
	}
	w.prev = unsafe { nil }
	w.next = unsafe { nil }
	w.linked = false
}

fn unlink_pop_waiter[T](mut st ChannelState[T], w_in &ChannelWaiter) {
	mut w := unsafe { &ChannelWaiter(w_in) }
	if !w.linked {
		return
	}
	if w.prev != unsafe { nil } {
		w.prev.next = w.next
	} else {
		st.pop_head = w.next
	}
	if w.next != unsafe { nil } {
		w.next.prev = w.prev
	} else {
		st.pop_tail = w.prev
	}
	w.prev = unsafe { nil }
	w.next = unsafe { nil }
	w.linked = false
}

fn wake_one_push_waiter[T](mut st ChannelState[T]) {
	if st.push_head != unsafe { nil } {
		mut w := st.push_head
		unlink_push_waiter(mut st, w)
		w.sem.post()
	}
}

fn wake_one_pop_waiter[T](mut st ChannelState[T]) {
	if st.pop_head != unsafe { nil } {
		mut w := st.pop_head
		unlink_pop_waiter(mut st, w)
		w.sem.post()
	}
}

struct ChannelState[T] {
mut:
	mtx            &sync.Mutex = unsafe { nil }
	ref_count      u64
	ring           queue.Ring[T]
	capacity       int
	policy         BackpressurePolicy
	zero_on_clear  bool
	closed         bool
	offered        u64
	enqueued       u64
	dequeued       u64
	dropped_newest u64
	dropped_oldest u64
	rejected_full  u64
	canceled_sends u64
	closed_sends   u64
	blocked_sends  u64
	high_water     int
	push_head      &ChannelWaiter = unsafe { nil }
	push_tail      &ChannelWaiter = unsafe { nil }
	pop_head       &ChannelWaiter = unsafe { nil }
	pop_tail       &ChannelWaiter = unsafe { nil }
}

// Channel is a thread-safe, ref-counted, bounded MPMC FIFO channel with explicit
// backpressure policy, cooperative Context cancellation, and exact conservation counters.
// Use clone_handle() before cross-thread handoff and destroy() on every owned handle.
pub struct Channel[T] {
mut:
	state &ChannelState[T] = unsafe { nil }
}

// new_channel constructs a Channel[T] from an explicit ChannelConfig.
pub fn new_channel[T](cfg ChannelConfig) !Channel[T] {
	cfg.validate()!
	ring := queue.new_ring_with_config[T](queue.RingConfig{
		capacity:      cfg.capacity
		zero_on_clear: cfg.zero_on_clear
	}) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == queue.err_overflow {
			return errors.new_literal(err_overflow, .invalid_input, 'channel capacity overflow')
		}
		return errors.new_literal(err_invalid_config, .invalid_input, 'channel allocation failed')
	}
	st := &ChannelState[T]{
		mtx:           sync.new_mutex()
		ref_count:     1
		ring:          ring
		capacity:      cfg.capacity
		policy:        cfg.backpressure
		zero_on_clear: cfg.zero_on_clear
	}
	return Channel[T]{
		state: st
	}
}

// clone_handle increments the shared reference count and returns an independent handle.
// Source handle must remain live during the call.
pub fn (ch &Channel[T]) clone_handle() !Channel[T] {
	if ch.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized channel')
	}
	mut st := unsafe { &ChannelState[T](ch.state) }
	st.mtx.lock()
	st.ref_count++
	st.mtx.unlock()
	return Channel[T]{
		state: st
	}
}

// try_send attempts to enqueue value without waiting or dropping.
// Returns true if enqueued, false if full, or err_closed / err_uninitialized.
pub fn (mut ch Channel[T]) try_send(value T) !bool {
	if ch.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized channel')
	}
	mut st := ch.state
	st.mtx.lock()
	st.offered++
	if st.closed {
		st.closed_sends++
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'channel is closed')
	}
	if st.ring.len() >= st.capacity {
		st.rejected_full++
		st.mtx.unlock()
		return false
	}
	st.ring.push(value) or {
		st.mtx.unlock()
		return err
	}
	st.enqueued++
	cur_len := st.ring.len()
	if cur_len > st.high_water {
		st.high_water = cur_len
	}
	wake_one_pop_waiter(mut st)
	st.mtx.unlock()
	return true
}

// send enqueues value according to the configured BackpressurePolicy and ctx.
pub fn (mut ch Channel[T]) send(mut ctx bctx.Context, value T) !SendResult[T] {
	if ch.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized channel')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	mut st := ch.state
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		st.mtx.lock()
		st.offered++
		st.canceled_sends++
		st.mtx.unlock()
		return map_ctx_error(code)
	}

	st.mtx.lock()
	if st.closed {
		st.offered++
		st.closed_sends++
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'channel is closed')
	}
	if st.ring.len() < st.capacity {
		st.ring.push(value) or {
			st.mtx.unlock()
			return err
		}
		st.offered++
		st.enqueued++
		cur_len := st.ring.len()
		if cur_len > st.high_water {
			st.high_water = cur_len
		}
		wake_one_pop_waiter(mut st)
		st.mtx.unlock()
		return SendResult[T]{
			status: .accepted
		}
	}

	match st.policy {
		.fail_fast {
			st.offered++
			st.rejected_full++
			st.mtx.unlock()
			return errors.new_literal(err_full, .limit_exceeded, 'channel is full')
		}
		.drop_newest {
			st.offered++
			st.dropped_newest++
			st.mtx.unlock()
			return SendResult[T]{
				status: .dropped_newest
			}
		}
		.drop_oldest {
			evicted := st.ring.pop() or {
				st.mtx.unlock()
				return errors.new_literal(err_uninitialized, .internal, 'ring invariant violated')
			}
			st.dropped_oldest++
			st.ring.push(value) or {
				st.mtx.unlock()
				return err
			}
			st.offered++
			st.enqueued++
			cur_len := st.ring.len()
			if cur_len > st.high_water {
				st.high_water = cur_len
			}
			wake_one_pop_waiter(mut st)
			st.mtx.unlock()
			return SendResult[T]{
				status:      .dropped_oldest
				has_evicted: true
				evicted:     evicted
			}
		}
		.block {
			st.mtx.unlock()
		}
		.unset {
			st.mtx.unlock()
			return errors.new_literal(err_invalid_config, .invalid_input, 'channel backpressure policy must not be unset')
		}
	}

	mut sem := sync.new_semaphore()
	mut w := &ChannelWaiter{
		sem: sem
	}
	mut reg := ctx.on_cancel(channel_cancel_wake_cb, voidptr(w)) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		if code == bctx.err_limit_exceeded {
			return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
		}
		st.mtx.lock()
		st.offered++
		st.canceled_sends++
		st.mtx.unlock()
		return map_ctx_error(code)
	}

	mut counted_block := false
	mut succeeded := false
	mut err_code_out := 0
	for {
		ctx_code := ctx.cause_code()
		if ctx_code != 0 {
			st.mtx.lock()
			if w.linked {
				unlink_push_waiter(mut st, w)
			} else if !st.closed && st.ring.len() < st.capacity {
				wake_one_push_waiter(mut st)
			}
			st.offered++
			st.canceled_sends++
			st.mtx.unlock()
			err_code_out = ctx_code
			break
		}
		st.mtx.lock()
		if st.closed {
			if w.linked {
				unlink_push_waiter(mut st, w)
			}
			st.offered++
			st.closed_sends++
			st.mtx.unlock()
			err_code_out = err_closed
			break
		}
		if st.ring.len() < st.capacity {
			st.ring.push(value) or {
				if w.linked {
					unlink_push_waiter(mut st, w)
				}
				st.mtx.unlock()
				reg.close()
				sem.destroy()
				unsafe {
					free(sem)
					free(w)
				}
				return err
			}
			st.offered++
			st.enqueued++
			cur_len := st.ring.len()
			if cur_len > st.high_water {
				st.high_water = cur_len
			}
			wake_one_pop_waiter(mut st)
			if w.linked {
				unlink_push_waiter(mut st, w)
			}
			st.mtx.unlock()
			succeeded = true
			break
		}
		if !w.linked {
			append_push_waiter(mut st, w)
			if !counted_block {
				st.blocked_sends++
				counted_block = true
			}
		}
		st.mtx.unlock()

		if rem := ctx.remaining() {
			if rem <= 0 {
				continue
			}
			slice := if rem > 20 * time.millisecond { 20 * time.millisecond } else { rem }
			w.sem.timed_wait(i64(slice))
		} else {
			w.sem.wait()
		}
	}

	reg.close()
	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}
	if !succeeded {
		if err_code_out == err_closed {
			return errors.new_literal(err_closed, .closed, 'channel is closed')
		}
		return map_ctx_error(err_code_out)
	}
	return SendResult[T]{
		status: .accepted
	}
}

// recv dequeues the oldest element, waiting cooperatively until an item is available,
// channel closes and drains (returning (T{}, false)), or ctx cancels / exceeds its deadline.
pub fn (mut ch Channel[T]) recv(mut ctx bctx.Context) !(T, bool) {
	if ch.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized channel')
	}
	check_ctx_ready(&ctx)!
	mut st := ch.state
	st.mtx.lock()
	if st.ring.len() > 0 {
		val := st.ring.pop() or {
			st.mtx.unlock()
			return errors.new_literal(err_uninitialized, .internal, 'ring invariant violated')
		}
		st.dequeued++
		wake_one_push_waiter(mut st)
		st.mtx.unlock()
		return val, true
	}
	if st.closed {
		st.mtx.unlock()
		return T{}, false
	}
	st.mtx.unlock()

	mut sem := sync.new_semaphore()
	mut w := &ChannelWaiter{
		sem: sem
	}
	mut reg := ctx.on_cancel(channel_cancel_wake_cb, voidptr(w)) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		if code == bctx.err_limit_exceeded {
			return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
		}
		return map_ctx_error(code)
	}

	mut val := T{}
	mut has_item := false
	mut eos := false
	mut err_code_out := 0
	for {
		ctx_code := ctx.cause_code()
		if ctx_code != 0 {
			st.mtx.lock()
			if w.linked {
				unlink_pop_waiter(mut st, w)
			} else if st.ring.len() > 0 || st.closed {
				wake_one_pop_waiter(mut st)
			}
			st.mtx.unlock()
			err_code_out = ctx_code
			break
		}
		st.mtx.lock()
		if st.ring.len() > 0 {
			val = st.ring.pop() or {
				if w.linked {
					unlink_pop_waiter(mut st, w)
				}
				st.mtx.unlock()
				reg.close()
				sem.destroy()
				unsafe {
					free(sem)
					free(w)
				}
				return errors.new_literal(err_uninitialized, .internal, 'ring invariant violated')
			}
			st.dequeued++
			wake_one_push_waiter(mut st)
			if w.linked {
				unlink_pop_waiter(mut st, w)
			}
			st.mtx.unlock()
			has_item = true
			break
		}
		if st.closed {
			if w.linked {
				unlink_pop_waiter(mut st, w)
			}
			st.mtx.unlock()
			eos = true
			break
		}
		if !w.linked {
			append_pop_waiter(mut st, w)
		}
		st.mtx.unlock()

		if rem := ctx.remaining() {
			if rem <= 0 {
				continue
			}
			slice := if rem > 20 * time.millisecond { 20 * time.millisecond } else { rem }
			w.sem.timed_wait(i64(slice))
		} else {
			w.sem.wait()
		}
	}

	reg.close()
	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}
	if has_item {
		return val, true
	}
	if eos {
		return T{}, false
	}
	return map_ctx_error(err_code_out)
}

// try_recv attempts to dequeue the oldest element without waiting.
pub fn (mut ch Channel[T]) try_recv() !TryRecvResult[T] {
	if ch.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized channel')
	}
	mut st := ch.state
	st.mtx.lock()
	if st.ring.len() > 0 {
		val := st.ring.pop() or {
			st.mtx.unlock()
			return errors.new_literal(err_uninitialized, .internal, 'ring invariant violated')
		}
		st.dequeued++
		wake_one_push_waiter(mut st)
		st.mtx.unlock()
		return TryRecvResult[T]{
			status: .item
			value:  val
		}
	}
	is_closed := st.closed
	st.mtx.unlock()
	if is_closed {
		return TryRecvResult[T]{
			status: .closed
		}
	}
	return TryRecvResult[T]{
		status: .empty
	}
}

// close marks ch as closed idempotently and wakes all blocked push and pop waiters.
// Existing queued items remain drainable in FIFO order.
pub fn (mut ch Channel[T]) close() {
	if ch.state == unsafe { nil } {
		return
	}
	mut st := ch.state
	st.mtx.lock()
	st.closed = true
	for st.push_head != unsafe { nil } {
		wake_one_push_waiter(mut st)
	}
	for st.pop_head != unsafe { nil } {
		wake_one_pop_waiter(mut st)
	}
	st.mtx.unlock()
}

// len returns the current number of queued elements (0 if uninitialized).
pub fn (ch &Channel[T]) len() int {
	if ch.state == unsafe { nil } {
		return 0
	}
	mut st := unsafe { &ChannelState[T](ch.state) }
	st.mtx.lock()
	n := st.ring.len()
	st.mtx.unlock()
	return n
}

// cap returns the fixed capacity of ch (0 if uninitialized).
pub fn (ch &Channel[T]) cap() int {
	if ch.state == unsafe { nil } {
		return 0
	}
	return ch.state.capacity
}

// is_closed reports whether ch has been closed (false if uninitialized).
pub fn (ch &Channel[T]) is_closed() bool {
	if ch.state == unsafe { nil } {
		return false
	}
	mut st := unsafe { &ChannelState[T](ch.state) }
	st.mtx.lock()
	c := st.closed
	st.mtx.unlock()
	return c
}

// stats returns an atomic snapshot of ch's conservation and diagnostic counters.
pub fn (ch &Channel[T]) stats() ChannelStats {
	if ch.state == unsafe { nil } {
		return ChannelStats{}
	}
	mut st := unsafe { &ChannelState[T](ch.state) }
	st.mtx.lock()
	s := ChannelStats{
		offered:        st.offered
		enqueued:       st.enqueued
		dequeued:       st.dequeued
		dropped_newest: st.dropped_newest
		dropped_oldest: st.dropped_oldest
		rejected_full:  st.rejected_full
		canceled_sends: st.canceled_sends
		closed_sends:   st.closed_sends
		blocked_sends:  st.blocked_sends
		high_water:     st.high_water
		current_len:    st.ring.len()
		capacity:       st.capacity
		closed:         st.closed
	}
	st.mtx.unlock()
	return s
}

// destroy drops this handle's reference idempotently and frees state when ref_count reaches 0.
pub fn (mut ch Channel[T]) destroy() {
	if ch.state == unsafe { nil } {
		return
	}
	mut st := ch.state
	ch.state = unsafe { nil }
	st.mtx.lock()
	if st.ref_count > 0 {
		st.ref_count--
	}
	should_free := st.ref_count == 0
	if should_free {
		st.closed = true
		for st.push_head != unsafe { nil } {
			wake_one_push_waiter(mut st)
		}
		for st.pop_head != unsafe { nil } {
			wake_one_pop_waiter(mut st)
		}
	}
	st.mtx.unlock()
	if should_free {
		st.mtx.destroy()
		st.ring.destroy()
		unsafe {
			free(st.mtx)
			free(st)
		}
	}
}
