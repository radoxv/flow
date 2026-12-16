module flow

import base.context as bctx
import base.errors
import memory
import storage.journal
import storage.pages
import tasks.byteio

// DeliveryMode selects honest checkpoint barrier ordering relative to sink delivery.
// Zero value .unset fails closed.
pub enum DeliveryMode {
	unset
	at_most_once
	at_least_once
}

// min_checkpoint_store_bytes returns the minimum max_total_bytes required to store
// and compact at least one FCKP checkpoint of maximum state length.
pub fn min_checkpoint_store_bytes(pipeline_id_len int, max_state_bytes u64) !u64 {
	if pipeline_id_len <= 0 || pipeline_id_len > max_pipeline_id_bytes {
		return errors.new_literal(err_invalid_config, .invalid_input, 'pipeline_id_len must be 1..256')
	}
	max_fckp := memory.checked_add_u64(u64(checkpoint_header_bytes + pipeline_id_len),
		max_state_bytes) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'checkpoint frame size overflow')
	}
	if max_fckp > u64(max_u32) - u64(2) * u64(journal.record_overhead_bytes) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'checkpoint frame exceeds u32 record framing limit')
	}
	three_fckp := memory.checked_mul_u64(3, max_fckp) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'checkpoint store size overflow')
	}
	total := memory.checked_add_u64(184, three_fckp) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'checkpoint store size overflow')
	}
	return total
}

// CheckpointStoreConfig configures a CheckpointStore backed by storage.journal.
pub struct CheckpointStoreConfig {
pub:
	pipeline_id     string
	delivery        DeliveryMode
	durability      pages.DurabilityMode
	recovery        journal.RecoveryMode
	max_state_bytes u64
	max_total_bytes u64
}

// validate verifies that all CheckpointStoreConfig fields and byte ceilings are valid.
pub fn (c CheckpointStoreConfig) validate() ! {
	if c.pipeline_id.len == 0 || c.pipeline_id.len > max_pipeline_id_bytes {
		return errors.new_literal(err_invalid_config, .invalid_input, 'pipeline_id length must be 1..256')
	}
	if c.delivery == .unset || c.durability == .unset || c.recovery == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'checkpoint policies must not be unset')
	}
	if c.max_total_bytes > u64(max_int) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_total_bytes exceeds max_int')
	}
	min_bytes := min_checkpoint_store_bytes(c.pipeline_id.len, c.max_state_bytes)!
	if c.max_total_bytes < min_bytes {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_total_bytes smaller than minimum checkpoint store size')
	}
}

// CheckpointMeta describes a persisted checkpoint's sequence, epoch, offset, and sync state.
pub struct CheckpointMeta {
pub:
	seq           u64
	epoch         u64
	source_offset u64
	watermark_ns  i64
	has_watermark bool
	delivery      DeliveryMode
	synced        bool
}

// Checkpoint is a single-owner decoded checkpoint; call destroy() idempotently under -gc none.
pub struct Checkpoint {
mut:
	seq_val      u64
	epoch_val    u64
	offset_val   u64
	wm_ns        i64
	has_wm       bool
	delivery_val DeliveryMode
	pipeline_id  string
	state        []u8
	initialized  bool
}

// seq returns the underlying journal sequence number of c.
pub fn (c &Checkpoint) seq() u64 {
	return if c.initialized { c.seq_val } else { 0 }
}

// epoch returns the strictly monotonic epoch of c.
pub fn (c &Checkpoint) epoch() u64 {
	return if c.initialized { c.epoch_val } else { 0 }
}

// source_offset returns the non-decreasing source offset of c.
pub fn (c &Checkpoint) source_offset() u64 {
	return if c.initialized { c.offset_val } else { 0 }
}

// watermark_ns returns the UTC watermark timestamp in nanoseconds (0 when !has_watermark()).
pub fn (c &Checkpoint) watermark_ns() i64 {
	return if c.initialized { c.wm_ns } else { 0 }
}

// has_watermark reports whether c carries a valid watermark timestamp.
pub fn (c &Checkpoint) has_watermark() bool {
	return c.initialized && c.has_wm
}

// delivery returns the DeliveryMode bound to c.
pub fn (c &Checkpoint) delivery() DeliveryMode {
	return if c.initialized { c.delivery_val } else { .unset }
}

// pipeline_id_view returns a non-owning view of c's pipeline_id.
pub fn (c &Checkpoint) pipeline_id_view() string {
	return if c.initialized { c.pipeline_id } else { '' }
}

// state_view returns a non-owning view of c's opaque state bytes.
pub fn (c &Checkpoint) state_view() []u8 {
	if !c.initialized {
		return []u8{}
	}
	return c.state
}

// destroy releases c's owned buffers idempotently under -gc none.
pub fn (mut c Checkpoint) destroy() {
	if !c.initialized {
		return
	}
	c.initialized = false
	if c.pipeline_id != '' {
		unsafe { c.pipeline_id.free() }
		c.pipeline_id = ''
	}
	if c.state.cap > 0 {
		unsafe { c.state.free() }
	}
	c.state = []u8{}
	c.seq_val = 0
	c.epoch_val = 0
	c.offset_val = 0
	c.wm_ns = 0
	c.has_wm = false
	c.delivery_val = .unset
}

fn clone_checkpoint_bytes(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return out
}

fn clone_checkpoint(c &Checkpoint) Checkpoint {
	if !c.initialized {
		return Checkpoint{}
	}
	return Checkpoint{
		seq_val:      c.seq_val
		epoch_val:    c.epoch_val
		offset_val:   c.offset_val
		wm_ns:        c.wm_ns
		has_wm:       c.has_wm
		delivery_val: c.delivery_val
		pipeline_id:  c.pipeline_id.clone()
		state:        clone_checkpoint_bytes(c.state)
		initialized:  true
	}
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

fn delivery_to_u8(d DeliveryMode) u8 {
	return match d {
		.at_most_once { u8(1) }
		.at_least_once { u8(2) }
		.unset { u8(0) }
	}
}

fn u8_to_delivery(v u8) !DeliveryMode {
	return match v {
		1 { DeliveryMode.at_most_once }
		2 { DeliveryMode.at_least_once }
		else {
			errors.new_literal(err_corrupt_checkpoint, .corrupt, 'invalid checkpoint delivery mode byte')
		}
	}
}

fn encode_fckp(pipeline_id string, delivery DeliveryMode, epoch u64, source_offset u64, watermark_ns i64, has_watermark bool, state []u8) []u8 {
	total := checkpoint_header_bytes + pipeline_id.len + state.len
	mut out := []u8{len: total, cap: total}
	out[0] = checkpoint_magic[0]
	out[1] = checkpoint_magic[1]
	out[2] = checkpoint_magic[2]
	out[3] = checkpoint_magic[3]
	write_u16_le(mut out, 4, checkpoint_format_version)
	out[6] = delivery_to_u8(delivery)
	out[7] = if has_watermark { u8(1) } else { u8(0) }
	write_u64_le(mut out, 8, epoch)
	write_u64_le(mut out, 16, source_offset)
	wm_u64 := if has_watermark { u64(watermark_ns) } else { u64(0) }
	write_u64_le(mut out, 24, wm_u64)
	write_u16_le(mut out, 32, u16(pipeline_id.len))
	write_u32_le(mut out, 34, u32(state.len))
	for i in 0 .. pipeline_id.len {
		out[checkpoint_header_bytes + i] = pipeline_id[i]
	}
	state_off := checkpoint_header_bytes + pipeline_id.len
	for i in 0 .. state.len {
		out[state_off + i] = state[i]
	}
	return out
}

fn decode_fckp(raw []u8, seq u64, expected_pid string, expected_delivery DeliveryMode, max_state_bytes u64) !Checkpoint {
	if raw.len < checkpoint_header_bytes {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'truncated FCKP checkpoint header')
	}
	if raw[0] != checkpoint_magic[0] || raw[1] != checkpoint_magic[1]
		|| raw[2] != checkpoint_magic[2] || raw[3] != checkpoint_magic[3] {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'invalid FCKP magic')
	}
	ver := read_u16_le(raw, 4)
	if ver != checkpoint_format_version {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'unsupported FCKP version')
	}
	deliv := u8_to_delivery(raw[6])!
	flags := raw[7]
	if (flags & ~u8(1)) != 0 {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'invalid FCKP flags')
	}
	has_wm := (flags & u8(1)) != 0
	epoch := read_u64_le(raw, 8)
	if epoch == 0 {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'FCKP epoch must be >= 1')
	}
	source_offset := read_u64_le(raw, 16)
	wm_raw := read_u64_le(raw, 24)
	if !has_wm && wm_raw != 0 {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'non-zero watermark_ns with has_watermark == false')
	}
	pid_len := int(read_u16_le(raw, 32))
	if pid_len <= 0 || pid_len > max_pipeline_id_bytes {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'invalid FCKP pipeline_id_len')
	}
	state_len := u64(read_u32_le(raw, 34))
	if state_len > max_state_bytes {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'FCKP state_len exceeds max_state_bytes')
	}
	expected_total := u64(checkpoint_header_bytes + pid_len) + state_len
	if u64(raw.len) != expected_total {
		return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'FCKP frame length mismatch')
	}
	if pid_len != expected_pid.len || deliv != expected_delivery {
		return errors.new_literal(err_checkpoint_conflict, .conflict, 'checkpoint pipeline_id or delivery mismatch')
	}
	for i in 0 .. pid_len {
		if raw[checkpoint_header_bytes + i] != expected_pid[i] {
			return errors.new_literal(err_checkpoint_conflict, .conflict, 'checkpoint pipeline_id or delivery mismatch')
		}
	}
	pid_str := expected_pid.clone()
	state_off := checkpoint_header_bytes + pid_len
	state_bytes := clone_checkpoint_bytes(raw[state_off..])
	return Checkpoint{
		seq_val:      seq
		epoch_val:    epoch
		offset_val:   source_offset
		wm_ns:        if has_wm { i64(wm_raw) } else { i64(0) }
		has_wm:       has_wm
		delivery_val: deliv
		pipeline_id:  pid_str
		state:        state_bytes
		initialized:  true
	}
}

fn map_journal_error(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		journal.err_invalid_config {
			errors.new_literal(err_invalid_config, .invalid_input, 'invalid checkpoint journal config')
		}
		journal.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'checkpoint store uninitialized')
		}
		journal.err_closed {
			errors.new_literal(err_closed, .closed, 'checkpoint store is closed')
		}
		journal.err_limit_exceeded {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'checkpoint store size limit exceeded')
		}
		journal.err_corrupt_record {
			errors.new_literal(err_corrupt_checkpoint, .corrupt, 'corrupt checkpoint journal record')
		}
		journal.err_io_failed {
			errors.new_literal(err_io_failed, .unavailable, 'checkpoint journal I/O failed')
		}
		journal.err_canceled {
			errors.new_literal(err_canceled, .canceled, 'checkpoint operation canceled')
		}
		journal.err_deadline_exceeded {
			errors.new_literal(err_deadline_exceeded, .timeout, 'checkpoint operation deadline exceeded')
		}
		journal.err_invalid_context {
			errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
		}
		journal.err_snapshot_misaligned {
			errors.new_literal(err_checkpoint_conflict, .conflict, 'checkpoint snapshot misaligned')
		}
		journal.err_buffer_too_small, journal.err_out_of_bounds {
			errors.new_literal(err_invalid_input, .invalid_input, 'checkpoint buffer or offset out of bounds')
		}
		else {
			errors.new_literal(err_io_failed, .unavailable, 'checkpoint journal error')
		}
	}
}

fn build_journal_config(cfg CheckpointStoreConfig) journal.JournalConfig {
	return journal.JournalConfig{
		durability:       cfg.durability
		checksum:         .crc32c
		recovery:         cfg.recovery
		max_record_bytes: u64(checkpoint_header_bytes + cfg.pipeline_id.len) + cfg.max_state_bytes
		max_total_bytes:  cfg.max_total_bytes
	}
}

// CheckpointStore persists FCKP checkpoints in a CRC32C-verified storage.journal.
// Single owner; call close() / destroy() idempotently under -gc none.
pub struct CheckpointStore {
mut:
	j               journal.Journal
	cfg             CheckpointStoreConfig
	last_ckpt       Checkpoint
	has_ckpt        bool
	last_epoch_val  u64
	synced_ep_val   u64
	last_offset_val u64
	ckpt_count      u64
	fenced          bool
	closed          bool
	initialized     bool
}

struct ReplayState {
mut:
	last_ckpt   Checkpoint
	has_ckpt    bool
	last_epoch  u64
	last_offset u64
	count       u64
}

const ckpt_bg_ctx = bctx.background()

fn next_replay_record(mut cur journal.ReplayCursor, mut j journal.Journal) !(journal.Record, bool) {
	return cur.next(&ckpt_bg_ctx, mut j)
}

fn checkpoint_bytes_equal(a []u8, b []u8) bool {
	if a.len != b.len {
		return false
	}
	for i in 0 .. a.len {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

fn replay_checkpoint_records(mut j journal.Journal, cfg CheckpointStoreConfig, mut rs ReplayState, snap_seq u64) !bool {
	mut cur := j.replay_from(1) or { return map_journal_error(err) }
	mut prefix_has := false
	mut prefix_epoch := u64(0)
	mut prefix_offset := u64(0)
	mut has_marker := false
	for {
		mut rec, has_more := next_replay_record(mut cur, mut j) or {
			cur.destroy()
			return map_journal_error(err)
		}
		if !has_more {
			break
		}
		if rec.kind() == .snapshot_marker {
			has_marker = true
			rec.destroy()
			continue
		}
		rec_seq := rec.seq()
		mut decoded := decode_fckp(rec.payload_view(), rec_seq, cfg.pipeline_id, cfg.delivery,
			cfg.max_state_bytes) or {
			code := errors.code_of(err)
			if rs.has_ckpt && code == err_checkpoint_conflict {
				errors.destroy_error(err)
				rec.destroy()
				cur.destroy()
				return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'journal record contradicts prior verified checkpoint delivery or pipeline_id')
			}
			rec.destroy()
			cur.destroy()
			return err
		}
		rec.destroy()
		if snap_seq > 0 && rec_seq <= snap_seq {
			if prefix_has && (decoded.epoch_val <= prefix_epoch || decoded.offset_val < prefix_offset) {
				decoded.destroy()
				cur.destroy()
				return errors.new_literal(err_checkpoint_conflict, .conflict, 'non-monotonic checkpoint in journal prefix')
			}
			prefix_has = true
			prefix_epoch = decoded.epoch_val
			prefix_offset = decoded.offset_val
			if rec_seq == snap_seq
				&& (decoded.epoch_val != rs.last_epoch || decoded.offset_val != rs.last_offset
					|| decoded.has_wm != rs.last_ckpt.has_wm || decoded.wm_ns != rs.last_ckpt.wm_ns
					|| decoded.delivery_val != rs.last_ckpt.delivery_val
					|| !checkpoint_bytes_equal(decoded.state, rs.last_ckpt.state)) {
				decoded.destroy()
				cur.destroy()
				return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'snapshot checkpoint content mismatch at snap_seq')
			}
			decoded.destroy()
			continue
		}
		if rs.has_ckpt && (decoded.epoch_val <= rs.last_epoch || decoded.offset_val < rs.last_offset) {
			decoded.destroy()
			cur.destroy()
			return errors.new_literal(err_checkpoint_conflict, .conflict, 'non-monotonic checkpoint in journal')
		}
		rs.last_ckpt.destroy()
		rs.last_ckpt = decoded
		rs.has_ckpt = true
		rs.last_epoch = decoded.epoch_val
		rs.last_offset = decoded.offset_val
		rs.count++
	}
	cur.destroy()
	return has_marker
}

fn init_checkpoint_store_from_journal(mut j journal.Journal, cfg CheckpointStoreConfig) !CheckpointStore {
	mut rs := ReplayState{}
	mut snap_seq := u64(0)

	mut snap_ok := true
	mut snap := j.latest_snapshot() or {
		snap_ok = false
		code := errors.code_of(err)
		if code != journal.err_out_of_bounds {
			return map_journal_error(err)
		}
		errors.destroy_error(err)
		journal.Snapshot{}
	}
	if snap_ok {
		snap_seq = snap.at_seq()
		if snap_seq == 0 {
			snap.destroy()
			return errors.new_literal(err_corrupt_checkpoint, .corrupt, 'checkpoint snapshot sequence must be >= 1')
		}
		mut decoded := decode_fckp(snap.payload_view(), snap_seq, cfg.pipeline_id, cfg.delivery,
			cfg.max_state_bytes) or {
			snap.destroy()
			return err
		}
		snap.destroy()
		rs.last_epoch = decoded.epoch_val
		rs.last_offset = decoded.offset_val
		rs.last_ckpt = decoded
		rs.has_ckpt = true
		rs.count = 1
	}

	has_marker := replay_checkpoint_records(mut j, cfg, mut rs, snap_seq) or {
		rs.last_ckpt.destroy()
		return err
	}

	// Finish interrupted compaction on open reusing the already-persisted snapshot (0 extra bytes).
	if snap_seq > 0 && (has_marker || (j.first_seq() > 0 && j.first_seq() <= snap_seq)) {
		_ = j.compact_before(snap_seq + 1) or {
			rs.last_ckpt.destroy()
			return map_journal_error(err)
		}
	}

	synced_ep := if j.synced_seq() > 0 && j.synced_seq() >= j.last_seq() {
		rs.last_epoch
	} else {
		u64(0)
	}
	return CheckpointStore{
		j:               j
		cfg:             CheckpointStoreConfig{
			pipeline_id:     cfg.pipeline_id.clone()
			delivery:        cfg.delivery
			durability:      cfg.durability
			recovery:        cfg.recovery
			max_state_bytes: cfg.max_state_bytes
			max_total_bytes: cfg.max_total_bytes
		}
		last_ckpt:       rs.last_ckpt
		has_ckpt:        rs.has_ckpt
		last_epoch_val:  rs.last_epoch
		synced_ep_val:   synced_ep
		last_offset_val: rs.last_offset
		ckpt_count:      rs.count
		initialized:     true
	}
}

// open_checkpoint_store_memory creates an in-memory CheckpointStore.
pub fn open_checkpoint_store_memory(cfg CheckpointStoreConfig) !CheckpointStore {
	cfg.validate()!
	jcfg := build_journal_config(cfg)
	mut j := journal.open_memory(jcfg) or { return map_journal_error(err) }
	mut st := init_checkpoint_store_from_journal(mut j, cfg) or {
		j.destroy()
		return err
	}
	return st
}

// open_checkpoint_store_file opens or creates a file-backed CheckpointStore at path.
pub fn open_checkpoint_store_file(path string, cfg CheckpointStoreConfig) !CheckpointStore {
	cfg.validate()!
	jcfg := build_journal_config(cfg)
	mut j := journal.open_file(path, jcfg) or { return map_journal_error(err) }
	mut st := init_checkpoint_store_from_journal(mut j, cfg) or {
		j.destroy()
		return err
	}
	return st
}

// open_checkpoint_store_memory_from_bytes opens an in-memory CheckpointStore from raw journal bytes.
pub fn open_checkpoint_store_memory_from_bytes(raw []u8, cfg CheckpointStoreConfig) !CheckpointStore {
	cfg.validate()!
	jcfg := build_journal_config(cfg)
	mut j := journal.open_memory_from_bytes(raw, jcfg) or { return map_journal_error(err) }
	mut st := init_checkpoint_store_from_journal(mut j, cfg) or {
		j.destroy()
		return err
	}
	return st
}

fn (s &CheckpointStore) check_ready() ! {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'checkpoint store uninitialized')
	}
	if s.closed {
		return errors.new_literal(err_closed, .closed, 'checkpoint store is closed')
	}
}

fn (s &CheckpointStore) check_writable() ! {
	s.check_ready()!
	if s.fenced {
		return errors.new_literal(err_io_failed, .unavailable, 'checkpoint store fenced after I/O or sync failure')
	}
}

fn (mut s CheckpointStore) map_and_fence_journal_error(err IError) IError {
	mapped := map_journal_error(err)
	if errors.code_of(mapped) == err_io_failed {
		s.fenced = true
	}
	return mapped
}

fn (mut s CheckpointStore) map_sync_error(err IError) IError {
	mapped := map_journal_error(err)
	s.fenced = true
	if errors.code_of(mapped) == err_io_failed {
		return mapped
	}
	errors.destroy_error(mapped)
	return errors.new_literal(err_io_failed, .unavailable, 'checkpoint journal sync failed')
}

// preflight_save validates that a checkpoint save would satisfy readiness, fencing,
// context, monotonicity, watermark, state size, and compaction headroom invariants.
pub fn (s &CheckpointStore) preflight_save(ctx &bctx.Context, epoch u64, source_offset u64, watermark_ns i64, has_watermark bool, state []u8) ! {
	s.check_writable()!
	check_ctx_ready(ctx)!
	if epoch == 0 || epoch <= s.last_epoch_val {
		return errors.new_literal(err_checkpoint_conflict, .conflict, 'checkpoint epoch must be strictly monotonic')
	}
	if s.has_ckpt && source_offset < s.last_offset_val {
		return errors.new_literal(err_checkpoint_conflict, .conflict, 'checkpoint source_offset must be non-decreasing')
	}
	if u64(state.len) > s.cfg.max_state_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'checkpoint state exceeds max_state_bytes')
	}
	if !has_watermark && watermark_ns != 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'watermark_ns must be 0 when has_watermark is false')
	}

	max_fckp := u64(checkpoint_header_bytes + s.cfg.pipeline_id.len) + s.cfg.max_state_bytes
	snapshot_headroom := u64(72) + max_fckp
	fckp_len := u64(checkpoint_header_bytes + s.cfg.pipeline_id.len) + u64(state.len)
	rec_bytes := u64(journal.record_overhead_bytes) + fckp_len
	needed := memory.checked_add_u64(s.j.size_bytes(), rec_bytes + snapshot_headroom) or {
		errors.destroy_error(err)
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'checkpoint store size overflow')
	}
	if needed > s.cfg.max_total_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'checkpoint exceeds max_total_bytes with compaction headroom')
	}
}

// save persists a new checkpoint, enforcing monotonic epoch, non-decreasing source_offset,
// max_state_bytes, and reserved compaction headroom inside max_total_bytes.
pub fn (mut s CheckpointStore) save(ctx &bctx.Context, epoch u64, source_offset u64, watermark_ns i64, has_watermark bool, state []u8) !CheckpointMeta {
	s.preflight_save(ctx, epoch, source_offset, watermark_ns, has_watermark, state)!

	payload := encode_fckp(s.cfg.pipeline_id, s.cfg.delivery, epoch, source_offset, watermark_ns,
		has_watermark, state)
	defer {
		unsafe { payload.free() }
	}
	meta := s.j.append(payload) or { return s.map_and_fence_journal_error(err) }

	s.last_ckpt.destroy()
	s.last_ckpt = Checkpoint{
		seq_val:      meta.seq
		epoch_val:    epoch
		offset_val:   source_offset
		wm_ns:        watermark_ns
		has_wm:       has_watermark
		delivery_val: s.cfg.delivery
		pipeline_id:  s.cfg.pipeline_id.clone()
		state:        clone_checkpoint_bytes(state)
		initialized:  true
	}
	s.has_ckpt = true
	s.last_epoch_val = epoch
	s.last_offset_val = source_offset
	if meta.synced {
		s.synced_ep_val = epoch
	}
	s.ckpt_count++

	return CheckpointMeta{
		seq:           meta.seq
		epoch:         epoch
		source_offset: source_offset
		watermark_ns:  watermark_ns
		has_watermark: has_watermark
		delivery:      s.cfg.delivery
		synced:        meta.synced
	}
}

// sync executes the underlying journal OS durability barrier and updates synced_epoch().
pub fn (mut s CheckpointStore) sync() ! {
	s.check_writable()!
	s.j.sync() or { return s.map_sync_error(err) }
	s.synced_ep_val = s.last_epoch_val
}

// latest returns an owned copy of the latest persisted checkpoint, or (Checkpoint{}, false) on cold start.
pub fn (s &CheckpointStore) latest() !(Checkpoint, bool) {
	s.check_ready()!
	if !s.has_ckpt {
		return Checkpoint{}, false
	}
	return clone_checkpoint(&s.last_ckpt), true
}

// compact snapshots the latest checkpoint and reclaims all superseded journal records.
// Returns net bytes reclaimed, or 0 as a no-op on an empty store.
pub fn (mut s CheckpointStore) compact() !u64 {
	s.check_writable()!
	if !s.has_ckpt {
		return 0
	}
	old_size := s.j.size_bytes()
	rep := s.j.recovery_report()
	if rep.snapshot_seq != s.j.last_seq() || s.j.last_seq() == 0 {
		payload := encode_fckp(s.last_ckpt.pipeline_id, s.last_ckpt.delivery_val, s.last_ckpt.epoch_val,
			s.last_ckpt.offset_val, s.last_ckpt.wm_ns, s.last_ckpt.has_wm, s.last_ckpt.state)
		defer {
			unsafe { payload.free() }
		}
		mut snap := s.j.snapshot(payload) or { return s.map_and_fence_journal_error(err) }
		snap.destroy()
	}
	_ = s.j.compact_before(s.j.next_seq()) or { return s.map_and_fence_journal_error(err) }
	new_size := s.j.size_bytes()
	return if old_size > new_size { old_size - new_size } else { u64(0) }
}

// copy_raw_bytes_into copies the raw journal bytes into dst.
pub fn (s &CheckpointStore) copy_raw_bytes_into(mut dst []u8) !int {
	s.check_ready()!
	return s.j.copy_raw_bytes_into(mut dst) or { return map_journal_error(err) }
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

// export_to streams valid journal bytes to writer while honoring context cancellation.
// Writer errors are returned unchanged.
pub fn (mut s CheckpointStore) export_to(ctx &bctx.Context, writer byteio.WriterRef) !u64 {
	s.check_ready()!
	check_ctx_ready(ctx)!
	mut guard := ExportWriterGuard{
		inner: writer
	}
	// Borrow the guard via a mutable parameter to keep it on the stack in V.
	written := s.export_with_guard(ctx, mut guard)!
	return written
}

fn (mut s CheckpointStore) export_with_guard(ctx &bctx.Context, mut guard ExportWriterGuard) !u64 {
	// Journal export invokes its writer synchronously and never retains user_data.
	guarded_writer := byteio.new_writer_ref(guarded_export_write, voidptr(&guard))!
	return s.j.export_to(ctx, guarded_writer) or {
		if guard.failed {
			return err
		}
		return map_journal_error(err)
	}
}

// last_epoch returns the latest persisted checkpoint epoch (0 if empty).
pub fn (s &CheckpointStore) last_epoch() u64 {
	return if s.initialized { s.last_epoch_val } else { 0 }
}

// synced_epoch returns the highest checkpoint epoch confirmed synced (0 if none).
pub fn (s &CheckpointStore) synced_epoch() u64 {
	return if s.initialized { s.synced_ep_val } else { 0 }
}

// last_offset returns the latest persisted source_offset (0 if empty).
pub fn (s &CheckpointStore) last_offset() u64 {
	return if s.initialized { s.last_offset_val } else { 0 }
}

// checkpoint_count returns the number of checkpoints observed or saved in this store.
pub fn (s &CheckpointStore) checkpoint_count() u64 {
	return if s.initialized { s.ckpt_count } else { 0 }
}

// size_bytes returns the current valid byte size of the backing journal.
pub fn (s &CheckpointStore) size_bytes() u64 {
	return if s.initialized { s.j.size_bytes() } else { 0 }
}

// delivery_mode returns the DeliveryMode configured for s.
pub fn (s &CheckpointStore) delivery_mode() DeliveryMode {
	return if s.initialized { s.cfg.delivery } else { .unset }
}

// recovery_report returns the underlying journal's RecoveryReport.
pub fn (s &CheckpointStore) recovery_report() journal.RecoveryReport {
	return if s.initialized { s.j.recovery_report() } else { journal.RecoveryReport{} }
}

// close closes the underlying journal idempotently.
pub fn (mut s CheckpointStore) close() ! {
	if !s.initialized || s.closed {
		return
	}
	s.closed = true
	s.j.close() or { return map_journal_error(err) }
}

// destroy releases all resources owned by s idempotently under -gc none.
pub fn (mut s CheckpointStore) destroy() {
	if !s.initialized {
		return
	}
	s.initialized = false
	s.closed = true
	s.j.destroy()
	s.last_ckpt.destroy()
	if s.cfg.pipeline_id != '' {
		unsafe { s.cfg.pipeline_id.free() }
	}
	s.cfg = CheckpointStoreConfig{}
	s.has_ckpt = false
	s.last_epoch_val = 0
	s.synced_ep_val = 0
	s.last_offset_val = 0
	s.ckpt_count = 0
	s.fenced = false
}

// run_checkpointed_batch executes honest checkpointed batch delivery:
// - .at_most_once: save() + sync() (when !meta.synced) BEFORE first sink.write;
// - .at_least_once: preflight_save(), then full batch sink.write prefix-retry BEFORE save().
pub fn run_checkpointed_batch[T](mut ctx bctx.Context, mut batch Batch[T], sink BatchSinkRef[T], mut store CheckpointStore, epoch u64, next_offset u64, watermark_ns i64, has_watermark bool, state []u8) !CheckpointMeta {
	check_ctx_ready(&ctx)!
	if !batch.is_initialized() || sink.write_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch or sink')
	}
	store.check_writable()!
	if store.cfg.delivery == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'checkpoint store delivery mode unset')
	}
	store.preflight_save(&ctx, epoch, next_offset, watermark_ns, has_watermark, state)!
	if !batch.is_empty() && batch.seq() == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'batch sequence overflow')
	}

	if store.cfg.delivery == .at_most_once {
		meta := store.save(&ctx, epoch, next_offset, watermark_ns, has_watermark, state)!
		mut out_meta := meta
		if !meta.synced {
			store.sync()!
			out_meta = CheckpointMeta{
				seq:           meta.seq
				epoch:         meta.epoch
				source_offset: meta.source_offset
				watermark_ns:  meta.watermark_ns
				has_watermark: meta.has_watermark
				delivery:      meta.delivery
				synced:        true
			}
		}
		_, _ := flush_batch_to_sink(mut ctx, mut batch, sink)!
		return out_meta
	}

	_, _ := flush_batch_to_sink(mut ctx, mut batch, sink)!
	return store.save(&ctx, epoch, next_offset, watermark_ns, has_watermark, state)
}
