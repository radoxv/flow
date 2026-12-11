// Module flow provides explicit-lifetime stream and batch processing primitives:
// bounded concurrent backpressure channels, bounded batches, zero-boxing
// pull/push operator pipelines, and storage.journal-backed checkpointing with
// honest at-most-once and at-least-once delivery semantics.
module flow

import base.context as bctx
import base.errors
import collections.hash

// V 0.5.3 -skip-unused codegen workaround for storage.pages.BufferPool.page_table.
fn init() {
	m := hash.HashMap[u64, int]{}
	_ = m.len()
}

// version is the current library release version matching v.mod.
pub const version = '0.1.0'
pub const checkpoint_magic = [u8(`F`), `C`, `K`, `P`]!
pub const checkpoint_format_version = u16(1)
pub const checkpoint_header_bytes = 38
pub const max_pipeline_id_bytes = 256

// Local stable error codes for module flow (50000..50099).
pub const err_invalid_config = 50001
pub const err_uninitialized = 50002
pub const err_closed = 50003
pub const err_full = 50004
pub const err_canceled = 50005
pub const err_deadline_exceeded = 50006
pub const err_invalid_context = 50007
pub const err_invalid_input = 50008
pub const err_limit_exceeded = 50009
pub const err_corrupt_checkpoint = 50010
pub const err_checkpoint_conflict = 50012
pub const err_io_failed = 50013
pub const err_overflow = 50014
pub const err_context_callbacks_full = 50015
pub const err_zero_progress = 50016

fn map_ctx_error(code int) IError {
	if code == bctx.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'flow operation canceled')
	}
	if code == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'flow operation deadline exceeded')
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
		return map_ctx_error(code)
	}
}
