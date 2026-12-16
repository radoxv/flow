module window

import base.errors
import memory

const fiba_max_keys = 8
const fiba_min_keys = 4
const fiba_max_height = 32

// FibaConfig configures a bounded Finger B-Tree Aggregator (Fiba[T]) for
// out-of-order sliding windows.
pub struct FibaConfig {
pub:
	capacity int
}

// validate verifies that FibaConfig has a positive capacity within safe i32 node-pool bounds.
pub fn (c FibaConfig) validate() ! {
	if c.capacity <= 0 || u64(c.capacity) > u64(max_i32 / 8) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'fiba capacity must be positive and within bounds')
	}
}

// FibaEntry pairs an event timestamp (UTC ns) and its aggregate value.
pub struct FibaEntry[T] {
pub:
	ts_ns i64
	value T
}

@[inline]
fn fiba_key_less(t1 i64, s1 u64, t2 i64, s2 u64) bool {
	return t1 < t2 || (t1 == t2 && s1 < s2)
}

@[inline]
fn fiba_key_le(t1 i64, s1 u64, t2 i64, s2 u64) bool {
	return t1 < t2 || (t1 == t2 && s1 <= s2)
}

// Fiba is a bounded Finger B+-Tree Aggregator supporting out-of-order inserts
// and timestamp/oldest evictions in O(log d) time where d is the distance from
// the nearest finger (amortized O(1) for in-order streams) and O(1) worst-case
// total aggregate query for any total associative operator CombineFn[T]
// (including non-invertible and non-commutative operators).
// Entries are ordered strictly by (ts_ns, insertion_seq), preserving arrival
// order among equal timestamps. Backed by preallocated flat memory.Buffer pools
// (0 allocations post-init; no fixed-size arrays in generic structs).
// T and all values returned by combine must be trivially-copyable, heap-free
// value types (clear() and destroy() release only raw backing storage under -gc none).
// Single-owner heap container; call destroy() idempotently under -gc none.
pub struct Fiba[T] {
mut:
	// Leaf node SoA pool (stride = fiba_max_keys = 8).
	leaf_ts       []i64
	leaf_seq      []u64
	leaf_val      memory.Buffer[T]
	leaf_agg      memory.Buffer[T]
	leaf_n        []u8
	leaf_parent   []i32
	leaf_pslot    []u8
	leaf_free     []i32
	leaf_cap      int
	leaf_free_top int
	leaf_alloc_hi int
	// Internal node SoA pool (stride = fiba_max_keys = 8).
	int_child    []i32
	int_sep_ts   []i64
	int_sep_seq  []u64
	int_max_ts   []i64
	int_max_seq  []u64
	int_agg      memory.Buffer[T]
	int_n        []u8
	int_parent   []i32
	int_pslot    []u8
	int_free     []i32
	int_cap      int
	int_free_top int
	int_alloc_hi int
	// Disjoint left and right finger spines (length = fiba_max_height).
	left_spine      []i32
	right_spine     []i32
	left_spine_agg  memory.Buffer[T]
	right_spine_agg memory.Buffer[T]
	root_mid        T
	has_root_mid    bool
	height          int
	root_id         i32 = -1
	len_val         int
	cap_val         int
	next_seq        u64          = 1
	combine         CombineFn[T] = unsafe { nil }
	initialized     bool
}

// new_fiba constructs a bounded Fiba[T] with explicit capacity and non-nil combine function.
pub fn new_fiba[T](cfg FibaConfig, combine CombineFn[T]) !Fiba[T] {
	cfg.validate()!
	if combine == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'fiba combine function must not be nil')
	}
	leaf_cap := cfg.capacity / 3 + 16
	int_cap := cfg.capacity / 8 + 16
	leaf_slots := leaf_cap * fiba_max_keys
	int_slots := int_cap * fiba_max_keys

	mut leaf_val := memory.buffer[T](leaf_slots) or { return map_memory_err(err) }
	mut leaf_agg := memory.Buffer[T]{}
	mut int_agg := memory.Buffer[T]{}
	mut left_spine_agg := memory.Buffer[T]{}
	mut right_spine_agg := memory.Buffer[T]{}

	mut ok := false
	defer {
		if !ok {
			leaf_val.destroy()
			leaf_agg.destroy()
			int_agg.destroy()
			left_spine_agg.destroy()
			right_spine_agg.destroy()
		}
	}

	leaf_agg = memory.buffer[T](leaf_cap) or { return map_memory_err(err) }
	int_agg = memory.buffer[T](int_cap) or { return map_memory_err(err) }
	left_spine_agg = memory.buffer[T](fiba_max_height) or { return map_memory_err(err) }
	right_spine_agg = memory.buffer[T](fiba_max_height) or { return map_memory_err(err) }

	ok = true
	return Fiba[T]{
		leaf_ts:         []i64{len: leaf_slots, cap: leaf_slots}
		leaf_seq:        []u64{len: leaf_slots, cap: leaf_slots}
		leaf_val:        leaf_val
		leaf_agg:        leaf_agg
		leaf_n:          []u8{len: leaf_cap, cap: leaf_cap}
		leaf_parent:     []i32{len: leaf_cap, cap: leaf_cap}
		leaf_pslot:      []u8{len: leaf_cap, cap: leaf_cap}
		leaf_free:       []i32{len: leaf_cap, cap: leaf_cap}
		leaf_cap:        leaf_cap
		int_child:       []i32{len: int_slots, cap: int_slots}
		int_sep_ts:      []i64{len: int_slots, cap: int_slots}
		int_sep_seq:     []u64{len: int_slots, cap: int_slots}
		int_max_ts:      []i64{len: int_cap, cap: int_cap}
		int_max_seq:     []u64{len: int_cap, cap: int_cap}
		int_agg:         int_agg
		int_n:           []u8{len: int_cap, cap: int_cap}
		int_parent:      []i32{len: int_cap, cap: int_cap}
		int_pslot:       []u8{len: int_cap, cap: int_cap}
		int_free:        []i32{len: int_cap, cap: int_cap}
		int_cap:         int_cap
		left_spine:      []i32{len: fiba_max_height, cap: fiba_max_height}
		right_spine:     []i32{len: fiba_max_height, cap: fiba_max_height}
		left_spine_agg:  left_spine_agg
		right_spine_agg: right_spine_agg
		height:          0
		root_id:         -1
		len_val:         0
		cap_val:         cfg.capacity
		next_seq:        1
		combine:         combine
		initialized:     true
	}
}

// is_valid reports whether f owns initialized backing pools and consistent metadata.
pub fn (f &Fiba[T]) is_valid() bool {
	if !f.initialized || f.cap_val <= 0 || f.len_val < 0 || f.len_val > f.cap_val
		|| f.height < 0 || f.height >= fiba_max_height || f.combine == unsafe { nil } {
		return false
	}
	if f.len_val == 0 && f.root_id != -1 {
		return false
	}
	if f.len_val > 0 && f.root_id < 0 {
		return false
	}
	return f.leaf_val.is_valid() && f.leaf_agg.is_valid() && f.int_agg.is_valid()
		&& f.left_spine_agg.is_valid() && f.right_spine_agg.is_valid()
		&& f.leaf_ts.len == f.leaf_cap * fiba_max_keys
		&& f.int_child.len == f.int_cap * fiba_max_keys
		&& f.left_spine.len == fiba_max_height && f.right_spine.len == fiba_max_height
}

// len returns the number of active entries in f (0 if uninitialized).
pub fn (f &Fiba[T]) len() int {
	if !f.is_valid() {
		return 0
	}
	return f.len_val
}

// cap returns the fixed capacity of f (0 if uninitialized).
pub fn (f &Fiba[T]) cap() int {
	if !f.is_valid() {
		return 0
	}
	return f.cap_val
}

// is_empty reports whether f contains zero entries (or is uninitialized).
pub fn (f &Fiba[T]) is_empty() bool {
	return !f.is_valid() || f.len_val == 0
}

// is_full reports whether f is valid and at its fixed capacity.
pub fn (f &Fiba[T]) is_full() bool {
	return f.is_valid() && f.len_val >= f.cap_val
}

// Low-level pool accessors (all indices guaranteed within preallocated bounds).
@[inline]
fn (f &Fiba[T]) l_ts(u i32, i int) i64 {
	return f.leaf_ts[int(u) * fiba_max_keys + i]
}

@[inline]
fn (f &Fiba[T]) l_seq(u i32, i int) u64 {
	return f.leaf_seq[int(u) * fiba_max_keys + i]
}

@[inline]
fn (f &Fiba[T]) l_val(u i32, i int) T {
	return f.leaf_val.at(int(u) * fiba_max_keys + i) or {
		errors.destroy_error(err)
		return T{}
	}
}

@[inline]
fn (mut f Fiba[T]) set_l_entry(u i32, i int, ts i64, seq u64, val T) {
	idx := int(u) * fiba_max_keys + i
	f.leaf_ts[idx] = ts
	f.leaf_seq[idx] = seq
	f.leaf_val.set(idx, val) or { errors.destroy_error(err) }
}

@[inline]
fn (f &Fiba[T]) l_n(u i32) int {
	return int(f.leaf_n[int(u)])
}

@[inline]
fn (mut f Fiba[T]) set_l_n(u i32, n int) {
	f.leaf_n[int(u)] = u8(n)
}

@[inline]
fn (f &Fiba[T]) l_agg(u i32) T {
	return f.leaf_agg.at(int(u)) or {
		errors.destroy_error(err)
		return T{}
	}
}

@[inline]
fn (mut f Fiba[T]) set_l_agg(u i32, agg T) {
	f.leaf_agg.set(int(u), agg) or { errors.destroy_error(err) }
}

@[inline]
fn (f &Fiba[T]) l_parent(u i32) i32 {
	return f.leaf_parent[int(u)]
}

@[inline]
fn (mut f Fiba[T]) set_l_parent(u i32, p i32, slot int) {
	f.leaf_parent[int(u)] = p
	f.leaf_pslot[int(u)] = u8(slot)
}

@[inline]
fn (f &Fiba[T]) l_pslot(u i32) int {
	return int(f.leaf_pslot[int(u)])
}

@[inline]
fn (f &Fiba[T]) i_child(u i32, i int) i32 {
	return f.int_child[int(u) * fiba_max_keys + i]
}

@[inline]
fn (f &Fiba[T]) i_sep_ts(u i32, i int) i64 {
	return f.int_sep_ts[int(u) * fiba_max_keys + i]
}

@[inline]
fn (f &Fiba[T]) i_sep_seq(u i32, i int) u64 {
	return f.int_sep_seq[int(u) * fiba_max_keys + i]
}

@[inline]
fn (mut f Fiba[T]) set_i_slot(u i32, i int, child i32, min_ts i64, min_seq u64) {
	idx := int(u) * fiba_max_keys + i
	f.int_child[idx] = child
	f.int_sep_ts[idx] = min_ts
	f.int_sep_seq[idx] = min_seq
}

@[inline]
fn (f &Fiba[T]) i_n(u i32) int {
	return int(f.int_n[int(u)])
}

@[inline]
fn (mut f Fiba[T]) set_i_n(u i32, n int) {
	f.int_n[int(u)] = u8(n)
}

@[inline]
fn (f &Fiba[T]) i_agg(u i32) T {
	return f.int_agg.at(int(u)) or {
		errors.destroy_error(err)
		return T{}
	}
}

@[inline]
fn (mut f Fiba[T]) set_i_agg(u i32, agg T) {
	f.int_agg.set(int(u), agg) or { errors.destroy_error(err) }
}

@[inline]
fn (f &Fiba[T]) i_max_ts(u i32) i64 {
	return f.int_max_ts[int(u)]
}

@[inline]
fn (f &Fiba[T]) i_max_seq(u i32) u64 {
	return f.int_max_seq[int(u)]
}

@[inline]
fn (mut f Fiba[T]) set_i_max(u i32, max_ts i64, max_seq u64) {
	f.int_max_ts[int(u)] = max_ts
	f.int_max_seq[int(u)] = max_seq
}

@[inline]
fn (f &Fiba[T]) i_parent(u i32) i32 {
	return f.int_parent[int(u)]
}

@[inline]
fn (mut f Fiba[T]) set_i_parent(u i32, p i32, slot int) {
	f.int_parent[int(u)] = p
	f.int_pslot[int(u)] = u8(slot)
}

@[inline]
fn (f &Fiba[T]) i_pslot(u i32) int {
	return int(f.int_pslot[int(u)])
}

@[inline]
fn (f &Fiba[T]) ls_id(lvl int) i32 {
	return f.left_spine[lvl]
}

@[inline]
fn (mut f Fiba[T]) set_ls_id(lvl int, id i32) {
	f.left_spine[lvl] = id
}

@[inline]
fn (f &Fiba[T]) rs_id(lvl int) i32 {
	return f.right_spine[lvl]
}

@[inline]
fn (mut f Fiba[T]) set_rs_id(lvl int, id i32) {
	f.right_spine[lvl] = id
}

@[inline]
fn (f &Fiba[T]) ls_agg(lvl int) T {
	return f.left_spine_agg.at(lvl) or {
		errors.destroy_error(err)
		return T{}
	}
}

@[inline]
fn (mut f Fiba[T]) set_ls_agg(lvl int, agg T) {
	f.left_spine_agg.set(lvl, agg) or { errors.destroy_error(err) }
}

@[inline]
fn (f &Fiba[T]) rs_agg(lvl int) T {
	return f.right_spine_agg.at(lvl) or {
		errors.destroy_error(err)
		return T{}
	}
}

@[inline]
fn (mut f Fiba[T]) set_rs_agg(lvl int, agg T) {
	f.right_spine_agg.set(lvl, agg) or { errors.destroy_error(err) }
}

fn (mut f Fiba[T]) alloc_leaf() !i32 {
	if f.leaf_free_top > 0 {
		f.leaf_free_top--
		id := f.leaf_free[f.leaf_free_top]
		f.set_l_n(id, 0)
		f.set_l_parent(id, -1, 0)
		return id
	}
	if f.leaf_alloc_hi >= f.leaf_cap {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'fiba leaf pool exhausted')
	}
	id := i32(f.leaf_alloc_hi)
	f.leaf_alloc_hi++
	f.set_l_n(id, 0)
	f.set_l_parent(id, -1, 0)
	return id
}

fn (mut f Fiba[T]) free_leaf(id i32) {
	f.set_l_n(id, 0)
	f.set_l_parent(id, -1, 0)
	f.leaf_free[f.leaf_free_top] = id
	f.leaf_free_top++
}

fn (mut f Fiba[T]) alloc_int() !i32 {
	if f.int_free_top > 0 {
		f.int_free_top--
		id := f.int_free[f.int_free_top]
		f.set_i_n(id, 0)
		f.set_i_parent(id, -1, 0)
		return id
	}
	if f.int_alloc_hi >= f.int_cap {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'fiba internal pool exhausted')
	}
	id := i32(f.int_alloc_hi)
	f.int_alloc_hi++
	f.set_i_n(id, 0)
	f.set_i_parent(id, -1, 0)
	return id
}

fn (mut f Fiba[T]) free_int(id i32) {
	f.set_i_n(id, 0)
	f.set_i_parent(id, -1, 0)
	f.int_free[f.int_free_top] = id
	f.int_free_top++
}

@[inline]
fn (f &Fiba[T]) child_min_ts(id i32, child_lvl int) i64 {
	return if child_lvl == 0 { f.l_ts(id, 0) } else { f.i_sep_ts(id, 0) }
}

@[inline]
fn (f &Fiba[T]) child_min_seq(id i32, child_lvl int) u64 {
	return if child_lvl == 0 { f.l_seq(id, 0) } else { f.i_sep_seq(id, 0) }
}

@[inline]
fn (f &Fiba[T]) child_max_ts(id i32, child_lvl int) i64 {
	return if child_lvl == 0 { f.l_ts(id, f.l_n(id) - 1) } else { f.i_max_ts(id) }
}

@[inline]
fn (f &Fiba[T]) child_max_seq(id i32, child_lvl int) u64 {
	return if child_lvl == 0 { f.l_seq(id, f.l_n(id) - 1) } else { f.i_max_seq(id) }
}

@[inline]
fn (f &Fiba[T]) child_agg(id i32, child_lvl int) T {
	return if child_lvl == 0 { f.l_agg(id) } else { f.i_agg(id) }
}

@[inline]
fn (mut f Fiba[T]) set_child_parent(id i32, child_lvl int, p i32, slot int) {
	if child_lvl == 0 {
		f.set_l_parent(id, p, slot)
	} else {
		f.set_i_parent(id, p, slot)
	}
}

fn (mut f Fiba[T]) recompute_leaf_agg(u i32) {
	n := f.l_n(u)
	if n <= 0 {
		return
	}
	mut acc := f.l_val(u, 0)
	for i := 1; i < n; i++ {
		acc = f.combine(acc, f.l_val(u, i))
	}
	f.set_l_agg(u, acc)
}

fn (mut f Fiba[T]) fold_int_children(u i32, child_lvl int, start int, end_excl int) T {
	mut acc := f.child_agg(f.i_child(u, start), child_lvl)
	for i := start + 1; i < end_excl; i++ {
		acc = f.combine(acc, f.child_agg(f.i_child(u, i), child_lvl))
	}
	return acc
}

fn (mut f Fiba[T]) sync_int_max(u i32, lvl int) {
	m := f.i_n(u)
	if m <= 0 {
		return
	}
	last_c := f.i_child(u, m - 1)
	f.set_i_max(u, f.child_max_ts(last_c, lvl - 1), f.child_max_seq(last_c, lvl - 1))
}

// Recompute aggregate metadata for internal node u at lvl >= 1 according to its
// current spine membership (off-spine, left_spine[lvl], right_spine[lvl], or root).
fn (mut f Fiba[T]) recompute_int_agg(u i32, lvl int) {
	m := f.i_n(u)
	child_lvl := lvl - 1
	f.sync_int_max(u, lvl)
	if lvl == f.height {
		if m >= 3 {
			f.root_mid = f.fold_int_children(u, child_lvl, 1, m - 1)
			f.has_root_mid = true
		} else {
			f.root_mid = T{}
			f.has_root_mid = false
		}
		return
	}
	if u == f.ls_id(lvl) {
		f.set_i_agg(u, f.fold_int_children(u, child_lvl, 1, m))
		return
	}
	if u == f.rs_id(lvl) {
		f.set_i_agg(u, f.fold_int_children(u, child_lvl, 0, m - 1))
		return
	}
	f.set_i_agg(u, f.fold_int_children(u, child_lvl, 0, m))
}

fn (mut f Fiba[T]) cascade_left_spine_agg(from_lvl int) {
	if f.height < 2 || from_lvl < 1 {
		return
	}
	top := if from_lvl >= f.height { f.height - 1 } else { from_lvl }
	for lvl := top; lvl >= 1; lvl-- {
		side := f.i_agg(f.ls_id(lvl))
		if lvl == f.height - 1 {
			f.set_ls_agg(lvl, side)
		} else {
			f.set_ls_agg(lvl, f.combine(side, f.ls_agg(lvl + 1)))
		}
	}
}

fn (mut f Fiba[T]) cascade_right_spine_agg(from_lvl int) {
	if f.height < 2 || from_lvl < 1 {
		return
	}
	top := if from_lvl >= f.height { f.height - 1 } else { from_lvl }
	for lvl := top; lvl >= 1; lvl-- {
		side := f.i_agg(f.rs_id(lvl))
		if lvl == f.height - 1 {
			f.set_rs_agg(lvl, side)
		} else {
			f.set_rs_agg(lvl, f.combine(f.rs_agg(lvl + 1), side))
		}
	}
}

// Re-walks left and right spines from root_id down to leaves and recomputes all
// spine aggregates (used only on rare height change: O(log n) amortized O(1)).
fn (mut f Fiba[T]) refresh_all_spines() {
	if f.len_val == 0 || f.root_id < 0 {
		f.height = 0
		f.root_id = -1
		f.has_root_mid = false
		f.root_mid = T{}
		return
	}
	if f.height == 0 {
		f.set_ls_id(0, f.root_id)
		f.set_rs_id(0, f.root_id)
		f.has_root_mid = false
		f.root_mid = T{}
		return
	}
	mut cur_l := f.root_id
	mut cur_r := f.root_id
	for lvl := f.height; lvl >= 1; lvl-- {
		f.set_ls_id(lvl, cur_l)
		f.set_rs_id(lvl, cur_r)
		cur_l = f.i_child(cur_l, 0)
		cur_r = f.i_child(cur_r, f.i_n(cur_r) - 1)
	}
	f.set_ls_id(0, cur_l)
	f.set_rs_id(0, cur_r)
	for lvl := 1; lvl < f.height; lvl++ {
		f.recompute_int_agg(f.ls_id(lvl), lvl)
		f.recompute_int_agg(f.rs_id(lvl), lvl)
	}
	f.recompute_int_agg(f.root_id, f.height)
	f.cascade_left_spine_agg(f.height - 1)
	f.cascade_right_spine_agg(f.height - 1)
}

// Walk upward from an internal node u at start_lvl, updating sep[slot], max,
// and agg until hitting a spine node or root, then cascade that spine's aggs.
fn (mut f Fiba[T]) propagate_up_from_int(start_u i32, start_lvl int) {
	mut cur := start_u
	mut lvl := start_lvl
	for {
		f.recompute_int_agg(cur, lvl)
		if lvl == f.height {
			return
		}
		if cur == f.ls_id(lvl) {
			f.cascade_left_spine_agg(lvl)
			return
		}
		if cur == f.rs_id(lvl) {
			p := f.i_parent(cur)
			slot := f.i_pslot(cur)
			f.set_i_slot(p, slot, cur, f.i_sep_ts(cur, 0), f.i_sep_seq(cur, 0))
			f.cascade_right_spine_agg(lvl)
			return
		}
		p := f.i_parent(cur)
		slot := f.i_pslot(cur)
		f.set_i_slot(p, slot, cur, f.i_sep_ts(cur, 0), f.i_sep_seq(cur, 0))
		cur = p
		lvl++
	}
}

// Propagate an update to leaf_u (whose leaf_agg is already up to date).
fn (mut f Fiba[T]) propagate_up_from_leaf(leaf_u i32) {
	if f.height == 0 {
		return
	}
	p := f.l_parent(leaf_u)
	slot := f.l_pslot(leaf_u)
	f.set_i_slot(p, slot, leaf_u, f.l_ts(leaf_u, 0), f.l_seq(leaf_u, 0))
	if leaf_u == f.ls_id(0) || leaf_u == f.rs_id(0) {
		// Neither L_0 nor R_0 contributes to parent's side_agg or root_mid.
		if f.height == 1 {
			f.sync_int_max(p, 1)
		} else if leaf_u == f.rs_id(0) {
			f.sync_int_max(p, 1)
		}
		return
	}
	f.propagate_up_from_int(p, 1)
}

fn (f &Fiba[T]) find_leaf_pos(u i32, ts_ns i64, seq u64) int {
	n := f.l_n(u)
	mut pos := 0
	for pos < n && fiba_key_less(f.l_ts(u, pos), f.l_seq(u, pos), ts_ns, seq) {
		pos++
	}
	return pos
}

fn (mut f Fiba[T]) leaf_insert_nonfull(u i32, pos int, ts_ns i64, seq u64, val T) {
	n := f.l_n(u)
	for i := n; i > pos; i-- {
		f.set_l_entry(u, i, f.l_ts(u, i - 1), f.l_seq(u, i - 1), f.l_val(u, i - 1))
	}
	f.set_l_entry(u, pos, ts_ns, seq, val)
	f.set_l_n(u, n + 1)
}

// Split full leaf u (n == 8) while inserting (ts_ns, seq, val) at pos (0..8)
// without any fixed-size generic scratch array. Returns new right leaf ID.
fn (mut f Fiba[T]) leaf_split_insert(u i32, pos int, ts_ns i64, seq u64, val T) !i32 {
	r := f.alloc_leaf()!
	if pos <= 4 {
		for j := 0; j < 4; j++ {
			f.set_l_entry(r, j, f.l_ts(u, 4 + j), f.l_seq(u, 4 + j), f.l_val(u, 4 + j))
		}
		f.set_l_n(r, 4)
		for i := 4; i > pos; i-- {
			f.set_l_entry(u, i, f.l_ts(u, i - 1), f.l_seq(u, i - 1), f.l_val(u, i - 1))
		}
		f.set_l_entry(u, pos, ts_ns, seq, val)
		f.set_l_n(u, 5)
	} else {
		r_pos := pos - 4
		for j := 0; j < r_pos; j++ {
			f.set_l_entry(r, j, f.l_ts(u, 4 + j), f.l_seq(u, 4 + j), f.l_val(u, 4 + j))
		}
		f.set_l_entry(r, r_pos, ts_ns, seq, val)
		for j := r_pos; j < 4; j++ {
			f.set_l_entry(r, j + 1, f.l_ts(u, 4 + j), f.l_seq(u, 4 + j), f.l_val(u, 4 + j))
		}
		f.set_l_n(r, 5)
		f.set_l_n(u, 4)
	}
	f.recompute_leaf_agg(u)
	f.recompute_leaf_agg(r)
	return r
}

// Insert new_child immediately after left_slot inside internal node p (at p_lvl >= 1),
// splitting p upward as needed and maintaining all spine pointers and aggregates.
fn (mut f Fiba[T]) insert_child_into_parent(p_id i32, p_lvl int, left_slot int, new_child i32) ! {
	child_lvl := p_lvl - 1
	// Refresh left_slot's separator in p first.
	left_child := f.i_child(p_id, left_slot)
	f.set_i_slot(p_id, left_slot, left_child, f.child_min_ts(left_child, child_lvl),
		f.child_min_seq(left_child, child_lvl))

	ins_pos := left_slot + 1
	m := f.i_n(p_id)
	nc_min_ts := f.child_min_ts(new_child, child_lvl)
	nc_min_seq := f.child_min_seq(new_child, child_lvl)

	if m < fiba_max_keys {
		for i := m; i > ins_pos; i-- {
			c := f.i_child(p_id, i - 1)
			f.set_i_slot(p_id, i, c, f.i_sep_ts(p_id, i - 1), f.i_sep_seq(p_id, i - 1))
			f.set_child_parent(c, child_lvl, p_id, i)
		}
		f.set_i_slot(p_id, ins_pos, new_child, nc_min_ts, nc_min_seq)
		f.set_child_parent(new_child, child_lvl, p_id, ins_pos)
		f.set_i_n(p_id, m + 1)
		// If p_id is on the right spine and new_child became the new rightmost child:
		if p_id == f.rs_id(p_lvl) && ins_pos == m {
			f.set_rs_id(child_lvl, new_child)
			// Previous rightmost child (left_child) moved off right_spine[child_lvl].
			if child_lvl >= 1 {
				f.recompute_int_agg(left_child, child_lvl)
				f.recompute_int_agg(new_child, child_lvl)
			}
		}
		f.propagate_up_from_int(p_id, p_lvl)
		// If new_child became right_spine[child_lvl] and child_lvl >= 1, cascade below p_lvl too.
		if child_lvl >= 1 && new_child == f.rs_id(child_lvl) {
			f.cascade_right_spine_agg(p_lvl)
		}
		return
	}

	// Internal node p_id is full (m == 8): split into (p_id, r_node) of sizes (4, 5) or (5, 4).
	was_left_spine := p_id == f.ls_id(p_lvl)
	was_right_spine := p_id == f.rs_id(p_lvl)
	r_node := f.alloc_int()!
	if ins_pos <= 4 {
		for j := 0; j < 4; j++ {
			c := f.i_child(p_id, 4 + j)
			f.set_i_slot(r_node, j, c, f.i_sep_ts(p_id, 4 + j), f.i_sep_seq(p_id, 4 + j))
			f.set_child_parent(c, child_lvl, r_node, j)
		}
		f.set_i_n(r_node, 4)
		for i := 4; i > ins_pos; i-- {
			c := f.i_child(p_id, i - 1)
			f.set_i_slot(p_id, i, c, f.i_sep_ts(p_id, i - 1), f.i_sep_seq(p_id, i - 1))
			f.set_child_parent(c, child_lvl, p_id, i)
		}
		f.set_i_slot(p_id, ins_pos, new_child, nc_min_ts, nc_min_seq)
		f.set_child_parent(new_child, child_lvl, p_id, ins_pos)
		f.set_i_n(p_id, 5)
	} else {
		r_pos := ins_pos - 4
		for j := 0; j < r_pos; j++ {
			c := f.i_child(p_id, 4 + j)
			f.set_i_slot(r_node, j, c, f.i_sep_ts(p_id, 4 + j), f.i_sep_seq(p_id, 4 + j))
			f.set_child_parent(c, child_lvl, r_node, j)
		}
		f.set_i_slot(r_node, r_pos, new_child, nc_min_ts, nc_min_seq)
		f.set_child_parent(new_child, child_lvl, r_node, r_pos)
		for j := r_pos; j < 4; j++ {
			c := f.i_child(p_id, 4 + j)
			f.set_i_slot(r_node, j + 1, c, f.i_sep_ts(p_id, 4 + j), f.i_sep_seq(p_id, 4 + j))
			f.set_child_parent(c, child_lvl, r_node, j + 1)
		}
		f.set_i_n(r_node, 5)
		f.set_i_n(p_id, 4)
	}

	// If p_id was the root, create a new root and increment height.
	if p_lvl == f.height {
		if f.height + 1 >= fiba_max_height {
			f.free_int(r_node)
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'fiba max height exceeded')
		}
		new_root := f.alloc_int()!
		f.sync_int_max(p_id, p_lvl)
		f.sync_int_max(r_node, p_lvl)
		f.set_i_slot(new_root, 0, p_id, f.i_sep_ts(p_id, 0), f.i_sep_seq(p_id, 0))
		f.set_i_slot(new_root, 1, r_node, f.i_sep_ts(r_node, 0), f.i_sep_seq(r_node, 0))
		f.set_i_n(new_root, 2)
		f.set_i_parent(new_root, -1, 0)
		f.set_i_parent(p_id, new_root, 0)
		f.set_i_parent(r_node, new_root, 1)
		f.root_id = new_root
		f.height++
		// If old rightmost child moved off-spine during this split, fix its agg before spine refresh.
		if child_lvl >= 1 && left_child != f.i_child(r_node, f.i_n(r_node) - 1) {
			f.recompute_int_agg(left_child, child_lvl)
		}
		f.refresh_all_spines()
		return
	}

	// Non-root internal split: update right_spine[p_lvl] if p_id was on right spine.
	if was_right_spine {
		f.set_rs_id(p_lvl, r_node)
		if ins_pos == 8 {
			f.set_rs_id(child_lvl, new_child)
			if child_lvl >= 1 {
				f.recompute_int_agg(left_child, child_lvl)
				f.recompute_int_agg(new_child, child_lvl)
			}
		}
	}
	f.recompute_int_agg(p_id, p_lvl)
	f.recompute_int_agg(r_node, p_lvl)
	gp := f.i_parent(p_id)
	p_slot := f.i_pslot(p_id)
	f.insert_child_into_parent(gp, p_lvl + 1, p_slot, r_node)!
	if was_left_spine && p_lvl >= 1 {
		f.cascade_left_spine_agg(p_lvl)
	}
	if was_right_spine && p_lvl >= 1 {
		f.cascade_right_spine_agg(p_lvl)
	}
}

fn (f &Fiba[T]) descend_to_leaf(start_u i32, start_lvl int, ts_ns i64, seq u64) i32 {
	mut cur := start_u
	mut lvl := start_lvl
	for lvl > 0 {
		m := f.i_n(cur)
		mut j := 0
		for j + 1 < m && fiba_key_le(f.i_sep_ts(cur, j + 1), f.i_sep_seq(cur, j + 1), ts_ns, seq) {
			j++
		}
		cur = f.i_child(cur, j)
		lvl--
	}
	return cur
}

// insert adds (ts_ns, val) in O(log d) time where d is out-of-order distance
// from the nearest finger (amortized O(1) for in-order arrivals).
// Fails closed with err_limit_exceeded when f is full (leaving state unchanged).
pub fn (mut f Fiba[T]) insert(ts_ns i64, val T) ! {
	if !f.initialized || f.combine == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	if f.len_val >= f.cap_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'fiba capacity exceeded')
	}
	if f.next_seq == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'fiba sequence overflow')
	}
	seq := f.next_seq
	f.next_seq++

	// Case 0: empty tree.
	if f.len_val == 0 {
		u := f.alloc_leaf()!
		f.set_l_entry(u, 0, ts_ns, seq, val)
		f.set_l_n(u, 1)
		f.set_l_agg(u, val)
		f.root_id = u
		f.height = 0
		f.set_ls_id(0, u)
		f.set_rs_id(0, u)
		f.len_val = 1
		return
	}

	// Case 1: single leaf root (height == 0).
	if f.height == 0 {
		u := f.root_id
		n := f.l_n(u)
		if n < fiba_max_keys {
			if fiba_key_le(f.l_ts(u, n - 1), f.l_seq(u, n - 1), ts_ns, seq) {
				f.set_l_entry(u, n, ts_ns, seq, val)
				f.set_l_n(u, n + 1)
				f.set_l_agg(u, f.combine(f.l_agg(u), val))
			} else {
				pos := f.find_leaf_pos(u, ts_ns, seq)
				f.leaf_insert_nonfull(u, pos, ts_ns, seq, val)
				f.recompute_leaf_agg(u)
			}
			f.len_val++
			return
		}
		pos := f.find_leaf_pos(u, ts_ns, seq)
		r := f.leaf_split_insert(u, pos, ts_ns, seq, val)!
		rt := f.alloc_int()!
		f.set_i_slot(rt, 0, u, f.l_ts(u, 0), f.l_seq(u, 0))
		f.set_i_slot(rt, 1, r, f.l_ts(r, 0), f.l_seq(r, 0))
		f.set_i_n(rt, 2)
		f.set_i_parent(rt, -1, 0)
		f.set_l_parent(u, rt, 0)
		f.set_l_parent(r, rt, 1)
		f.root_id = rt
		f.height = 1
		f.len_val++
		f.refresh_all_spines()
		return
	}

	// Case 2: multi-level tree (height >= 1).
	r0 := f.rs_id(0)
	// Fast path A: right finger (in-order / near-rightmost).
	if fiba_key_le(f.l_ts(r0, 0), f.l_seq(r0, 0), ts_ns, seq) {
		n := f.l_n(r0)
		if n < fiba_max_keys {
			if fiba_key_le(f.l_ts(r0, n - 1), f.l_seq(r0, n - 1), ts_ns, seq) {
				f.set_l_entry(r0, n, ts_ns, seq, val)
				f.set_l_n(r0, n + 1)
				f.set_l_agg(r0, f.combine(f.l_agg(r0), val))
			} else {
				pos := f.find_leaf_pos(r0, ts_ns, seq)
				f.leaf_insert_nonfull(r0, pos, ts_ns, seq, val)
				f.recompute_leaf_agg(r0)
			}
			f.len_val++
			return
		}
		pos := f.find_leaf_pos(r0, ts_ns, seq)
		new_r := f.leaf_split_insert(r0, pos, ts_ns, seq, val)!
		f.len_val++
		p := f.l_parent(r0)
		slot := f.l_pslot(r0)
		f.insert_child_into_parent(p, 1, slot, new_r)!
		return
	}

	// Fast path B: left finger (near-oldest).
	l0 := f.ls_id(0)
	l0_n := f.l_n(l0)
	if fiba_key_le(ts_ns, seq, f.l_ts(l0, l0_n - 1), f.l_seq(l0, l0_n - 1)) {
		if l0_n < fiba_max_keys {
			pos := f.find_leaf_pos(l0, ts_ns, seq)
			f.leaf_insert_nonfull(l0, pos, ts_ns, seq, val)
			f.recompute_leaf_agg(l0)
			f.len_val++
			return
		}
		pos := f.find_leaf_pos(l0, ts_ns, seq)
		new_sib := f.leaf_split_insert(l0, pos, ts_ns, seq, val)!
		f.len_val++
		p := f.l_parent(l0)
		slot := f.l_pslot(l0)
		f.insert_child_into_parent(p, 1, slot, new_sib)!
		return
	}

	// General out-of-order path: lockstep climb up right_spine and left_spine in O(log d).
	mut start_u := f.root_id
	mut start_lvl := f.height
	for lvl := 1; lvl < f.height; lvl++ {
		ru := f.rs_id(lvl)
		if fiba_key_le(f.i_sep_ts(ru, 0), f.i_sep_seq(ru, 0), ts_ns, seq) {
			start_u = ru
			start_lvl = lvl
			break
		}
		lu := f.ls_id(lvl)
		if fiba_key_le(ts_ns, seq, f.i_max_ts(lu), f.i_max_seq(lu)) {
			start_u = lu
			start_lvl = lvl
			break
		}
	}

	target_leaf := f.descend_to_leaf(start_u, start_lvl, ts_ns, seq)
	tn := f.l_n(target_leaf)
	pos := f.find_leaf_pos(target_leaf, ts_ns, seq)
	if tn < fiba_max_keys {
		f.leaf_insert_nonfull(target_leaf, pos, ts_ns, seq, val)
		f.recompute_leaf_agg(target_leaf)
		f.len_val++
		f.propagate_up_from_leaf(target_leaf)
		return
	}
	new_sib := f.leaf_split_insert(target_leaf, pos, ts_ns, seq, val)!
	f.len_val++
	p := f.l_parent(target_leaf)
	slot := f.l_pslot(target_leaf)
	f.insert_child_into_parent(p, 1, slot, new_sib)!
}

// Rebalance internal node u at lvl >= 1 after losing a child (u may have < fiba_min_keys children).
fn (mut f Fiba[T]) rebalance_internal(u i32, lvl int) {
	m := f.i_n(u)
	if lvl == f.height {
		if m == 1 {
			sole := f.i_child(u, 0)
			f.set_child_parent(sole, lvl - 1, -1, 0)
			f.free_int(u)
			f.root_id = sole
			f.height--
			f.refresh_all_spines()
			return
		}
		f.recompute_int_agg(u, lvl)
		return
	}
	if m >= fiba_min_keys {
		f.propagate_up_from_int(u, lvl)
		return
	}

	p := f.i_parent(u)
	slot := f.i_pslot(u)
	pm := f.i_n(p)
	child_lvl := lvl - 1

	// Try steal leftmost child from right sibling.
	if slot + 1 < pm {
		rs := f.i_child(p, slot + 1)
		rs_m := f.i_n(rs)
		if rs_m > fiba_min_keys {
			stolen := f.i_child(rs, 0)
			stolen_ts := f.i_sep_ts(rs, 0)
			stolen_seq := f.i_sep_seq(rs, 0)
			f.set_i_slot(u, m, stolen, stolen_ts, stolen_seq)
			f.set_child_parent(stolen, child_lvl, u, m)
			f.set_i_n(u, m + 1)
			for j := 0; j + 1 < rs_m; j++ {
				c := f.i_child(rs, j + 1)
				f.set_i_slot(rs, j, c, f.i_sep_ts(rs, j + 1), f.i_sep_seq(rs, j + 1))
				f.set_child_parent(c, child_lvl, rs, j)
			}
			f.set_i_n(rs, rs_m - 1)
			f.set_i_slot(p, slot, u, f.i_sep_ts(u, 0), f.i_sep_seq(u, 0))
			f.set_i_slot(p, slot + 1, rs, f.i_sep_ts(rs, 0), f.i_sep_seq(rs, 0))
			f.recompute_int_agg(u, lvl)
			f.recompute_int_agg(rs, lvl)
			if u == f.ls_id(lvl) {
				f.cascade_left_spine_agg(lvl)
			}
			if rs == f.rs_id(lvl) {
				f.cascade_right_spine_agg(lvl)
			}
			f.propagate_up_from_int(p, lvl + 1)
			return
		}
	}

	// Try steal rightmost child from left sibling.
	if slot > 0 {
		ls := f.i_child(p, slot - 1)
		ls_m := f.i_n(ls)
		if ls_m > fiba_min_keys {
			stolen := f.i_child(ls, ls_m - 1)
			stolen_ts := f.i_sep_ts(ls, ls_m - 1)
			stolen_seq := f.i_sep_seq(ls, ls_m - 1)
			for j := m; j > 0; j-- {
				c := f.i_child(u, j - 1)
				f.set_i_slot(u, j, c, f.i_sep_ts(u, j - 1), f.i_sep_seq(u, j - 1))
				f.set_child_parent(c, child_lvl, u, j)
			}
			f.set_i_slot(u, 0, stolen, stolen_ts, stolen_seq)
			f.set_child_parent(stolen, child_lvl, u, 0)
			f.set_i_n(u, m + 1)
			f.set_i_n(ls, ls_m - 1)
			f.set_i_slot(p, slot - 1, ls, f.i_sep_ts(ls, 0), f.i_sep_seq(ls, 0))
			f.set_i_slot(p, slot, u, f.i_sep_ts(u, 0), f.i_sep_seq(u, 0))
			f.recompute_int_agg(ls, lvl)
			f.recompute_int_agg(u, lvl)
			if ls == f.ls_id(lvl) {
				f.cascade_left_spine_agg(lvl)
			}
			if u == f.rs_id(lvl) {
				f.cascade_right_spine_agg(lvl)
			}
			f.propagate_up_from_int(p, lvl + 1)
			return
		}
	}

	// Merge u with an adjacent sibling.
	mut left_id := u
	mut right_id := i32(-1)
	mut right_slot := slot + 1
	if slot > 0 {
		left_id = f.i_child(p, slot - 1)
		right_id = u
		right_slot = slot
	} else {
		left_id = u
		right_id = f.i_child(p, slot + 1)
		right_slot = slot + 1
	}

	lm := f.i_n(left_id)
	rm := f.i_n(right_id)
	right_was_rs := right_id == f.rs_id(lvl)
	for j := 0; j < rm; j++ {
		c := f.i_child(right_id, j)
		f.set_i_slot(left_id, lm + j, c, f.i_sep_ts(right_id, j), f.i_sep_seq(right_id, j))
		f.set_child_parent(c, child_lvl, left_id, lm + j)
	}
	f.set_i_n(left_id, lm + rm)
	f.free_int(right_id)

	// Remove right_slot from p.
	for j := right_slot; j + 1 < pm; j++ {
		c := f.i_child(p, j + 1)
		f.set_i_slot(p, j, c, f.i_sep_ts(p, j + 1), f.i_sep_seq(p, j + 1))
		f.set_i_parent(c, p, j)
	}
	f.set_i_n(p, pm - 1)
	f.set_i_slot(p, right_slot - 1, left_id, f.i_sep_ts(left_id, 0), f.i_sep_seq(left_id, 0))

	if right_was_rs {
		f.set_rs_id(lvl, left_id)
	}
	// If p is the root and now has 1 child, rebalance_internal(p) collapses height and refreshes all spines.
	if lvl + 1 == f.height && f.i_n(p) == 1 {
		f.rebalance_internal(p, lvl + 1)
		return
	}
	f.recompute_int_agg(left_id, lvl)
	if left_id == f.ls_id(lvl) {
		f.cascade_left_spine_agg(lvl)
	}
	if left_id == f.rs_id(lvl) {
		f.cascade_right_spine_agg(lvl)
	}
	f.rebalance_internal(p, lvl + 1)
}

// Delete entry at pos from leaf_u and rebalance if needed.
fn (mut f Fiba[T]) delete_from_leaf(leaf_u i32, pos int) {
	n := f.l_n(leaf_u)
	for i := pos; i + 1 < n; i++ {
		f.set_l_entry(leaf_u, i, f.l_ts(leaf_u, i + 1), f.l_seq(leaf_u, i + 1), f.l_val(leaf_u,
			i + 1))
	}
	new_n := n - 1
	f.set_l_n(leaf_u, new_n)
	f.len_val--

	if f.height == 0 {
		if new_n == 0 {
			f.free_leaf(leaf_u)
			f.root_id = -1
			f.has_root_mid = false
			f.root_mid = T{}
		} else {
			f.recompute_leaf_agg(leaf_u)
		}
		return
	}

	// No underflow.
	if new_n >= fiba_min_keys {
		f.recompute_leaf_agg(leaf_u)
		if leaf_u == f.ls_id(0) {
			return
		}
		if leaf_u == f.rs_id(0) {
			if pos == 0 {
				p := f.l_parent(leaf_u)
				f.set_i_slot(p, f.l_pslot(leaf_u), leaf_u, f.l_ts(leaf_u, 0), f.l_seq(leaf_u,
					0))
			}
			return
		}
		f.propagate_up_from_leaf(leaf_u)
		return
	}

	// Leaf underflow (new_n < 4): borrow from sibling or merge.
	p := f.l_parent(leaf_u)
	slot := f.l_pslot(leaf_u)
	pm := f.i_n(p)

	// Try borrow from right sibling.
	if slot + 1 < pm {
		rs := f.i_child(p, slot + 1)
		rs_n := f.l_n(rs)
		if rs_n > fiba_min_keys {
			f.set_l_entry(leaf_u, new_n, f.l_ts(rs, 0), f.l_seq(rs, 0), f.l_val(rs, 0))
			f.set_l_n(leaf_u, new_n + 1)
			for j := 0; j + 1 < rs_n; j++ {
				f.set_l_entry(rs, j, f.l_ts(rs, j + 1), f.l_seq(rs, j + 1), f.l_val(rs, j + 1))
			}
			f.set_l_n(rs, rs_n - 1)
			f.recompute_leaf_agg(leaf_u)
			f.recompute_leaf_agg(rs)
			f.set_i_slot(p, slot, leaf_u, f.l_ts(leaf_u, 0), f.l_seq(leaf_u, 0))
			f.set_i_slot(p, slot + 1, rs, f.l_ts(rs, 0), f.l_seq(rs, 0))
			f.propagate_up_from_int(p, 1)
			return
		}
	}

	// Try borrow from left sibling.
	if slot > 0 {
		ls := f.i_child(p, slot - 1)
		ls_n := f.l_n(ls)
		if ls_n > fiba_min_keys {
			for j := new_n; j > 0; j-- {
				f.set_l_entry(leaf_u, j, f.l_ts(leaf_u, j - 1), f.l_seq(leaf_u, j - 1),
					f.l_val(leaf_u, j - 1))
			}
			f.set_l_entry(leaf_u, 0, f.l_ts(ls, ls_n - 1), f.l_seq(ls, ls_n - 1), f.l_val(ls,
				ls_n - 1))
			f.set_l_n(leaf_u, new_n + 1)
			f.set_l_n(ls, ls_n - 1)
			f.recompute_leaf_agg(ls)
			f.recompute_leaf_agg(leaf_u)
			f.set_i_slot(p, slot - 1, ls, f.l_ts(ls, 0), f.l_seq(ls, 0))
			f.set_i_slot(p, slot, leaf_u, f.l_ts(leaf_u, 0), f.l_seq(leaf_u, 0))
			f.propagate_up_from_int(p, 1)
			return
		}
	}

	// Merge leaf_u with an adjacent sibling.
	mut left_id := leaf_u
	mut right_id := i32(-1)
	mut right_slot := slot + 1
	if slot > 0 {
		left_id = f.i_child(p, slot - 1)
		right_id = leaf_u
		right_slot = slot
	} else {
		left_id = leaf_u
		right_id = f.i_child(p, slot + 1)
		right_slot = slot + 1
	}

	ln := f.l_n(left_id)
	rn := f.l_n(right_id)
	right_was_rs := right_id == f.rs_id(0)
	for j := 0; j < rn; j++ {
		f.set_l_entry(left_id, ln + j, f.l_ts(right_id, j), f.l_seq(right_id, j), f.l_val(right_id,
			j))
	}
	f.set_l_n(left_id, ln + rn)
	f.recompute_leaf_agg(left_id)
	f.free_leaf(right_id)

	for j := right_slot; j + 1 < pm; j++ {
		c := f.i_child(p, j + 1)
		f.set_i_slot(p, j, c, f.i_sep_ts(p, j + 1), f.i_sep_seq(p, j + 1))
		f.set_l_parent(c, p, j)
	}
	f.set_i_n(p, pm - 1)
	f.set_i_slot(p, right_slot - 1, left_id, f.l_ts(left_id, 0), f.l_seq(left_id, 0))
	if right_was_rs {
		f.set_rs_id(0, left_id)
	}
	f.rebalance_internal(p, 1)
}

// pop_oldest removes and returns the oldest entry (minimum (ts_ns, seq)) from
// the left finger in amortized O(1) time, failing closed with err_empty_window
// when f is empty.
pub fn (mut f Fiba[T]) pop_oldest() !FibaEntry[T] {
	if !f.initialized || f.combine == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	if f.len_val == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty fiba')
	}
	l0 := f.ls_id(0)
	entry := FibaEntry[T]{
		ts_ns: f.l_ts(l0, 0)
		value: f.l_val(l0, 0)
	}
	f.delete_from_leaf(l0, 0)
	return entry
}

// evict_before removes all entries with ts_ns < cutoff_ns from the left finger,
// returning the number of evicted entries (0 if none are strictly before cutoff_ns).
pub fn (mut f Fiba[T]) evict_before(cutoff_ns i64) !int {
	if !f.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	mut evicted := 0
	for f.len_val > 0 {
		l0 := f.ls_id(0)
		if f.l_ts(l0, 0) >= cutoff_ns {
			break
		}
		f.delete_from_leaf(l0, 0)
		evicted++
	}
	return evicted
}

// Find leftmost leaf whose subtree can contain an entry with timestamp == ts_ns.
fn (f &Fiba[T]) descend_to_first_ts(start_u i32, start_lvl int, ts_ns i64) i32 {
	mut cur := start_u
	mut lvl := start_lvl
	for lvl > 0 {
		m := f.i_n(cur)
		child_lvl := lvl - 1
		mut j := 0
		for j + 1 < m && f.child_max_ts(f.i_child(cur, j), child_lvl) < ts_ns {
			j++
		}
		cur = f.i_child(cur, j)
		lvl--
	}
	return cur
}

// evict_timestamp removes and returns the earliest entry with exact timestamp
// ts_ns, searching from the nearest finger in O(log d) time. Fails closed with
// err_empty_window when f is empty or err_invalid_input when ts_ns is not present.
pub fn (mut f Fiba[T]) evict_timestamp(ts_ns i64) !FibaEntry[T] {
	if !f.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	if f.len_val == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty fiba')
	}
	// Find leftmost leaf that can contain ts_ns.
	mut target := f.root_id
	if f.height > 0 {
		l0 := f.ls_id(0)
		l0_n := f.l_n(l0)
		r0 := f.rs_id(0)
		if ts_ns <= f.l_ts(l0, l0_n - 1) {
			target = l0
		} else if ts_ns > f.l_ts(r0, 0) {
			target = r0
		} else {
			mut start_u := f.root_id
			mut start_lvl := f.height
			for lvl := 1; lvl < f.height; lvl++ {
				lu := f.ls_id(lvl)
				if ts_ns <= f.i_max_ts(lu) {
					start_u = lu
					start_lvl = lvl
					break
				}
				ru := f.rs_id(lvl)
				if ts_ns > f.i_sep_ts(ru, 0) {
					start_u = ru
					start_lvl = lvl
					break
				}
			}
			target = f.descend_to_first_ts(start_u, start_lvl, ts_ns)
		}
	}
	tn := f.l_n(target)
	for i := 0; i < tn; i++ {
		t := f.l_ts(target, i)
		if t == ts_ns {
			entry := FibaEntry[T]{
				ts_ns: t
				value: f.l_val(target, i)
			}
			f.delete_from_leaf(target, i)
			return entry
		}
		if t > ts_ns {
			break
		}
	}
	return errors.new_literal(err_invalid_input, .invalid_input, 'timestamp not found in fiba')
}

// peek_oldest returns the oldest entry without mutating f.
pub fn (f &Fiba[T]) peek_oldest() !FibaEntry[T] {
	if !f.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	if f.len_val == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty fiba')
	}
	l0 := f.ls_id(0)
	return FibaEntry[T]{
		ts_ns: f.l_ts(l0, 0)
		value: f.l_val(l0, 0)
	}
}

// peek_newest returns the newest entry without mutating f.
pub fn (f &Fiba[T]) peek_newest() !FibaEntry[T] {
	if !f.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	if f.len_val == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty fiba')
	}
	r0 := f.rs_id(0)
	rn := f.l_n(r0)
	return FibaEntry[T]{
		ts_ns: f.l_ts(r0, rn - 1)
		value: f.l_val(r0, rn - 1)
	}
}

// query returns the total aggregate over all active entries in exact ascending
// (ts_ns, insertion_seq) order in worst-case O(1) time (<= 4 combines) without
// mutating f. Fails closed with err_empty_window when f is empty.
pub fn (f &Fiba[T]) query() !T {
	if !f.initialized || f.combine == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	if f.len_val == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty fiba')
	}
	if f.height == 0 {
		return f.l_agg(f.root_id)
	}
	l0_agg := f.l_agg(f.ls_id(0))
	r0_agg := f.l_agg(f.rs_id(0))
	if f.height == 1 {
		if f.has_root_mid {
			return f.combine(f.combine(l0_agg, f.root_mid), r0_agg)
		}
		return f.combine(l0_agg, r0_agg)
	}
	left_total := f.combine(l0_agg, f.ls_agg(1))
	right_total := f.combine(f.rs_agg(1), r0_agg)
	if f.has_root_mid {
		return f.combine(f.combine(left_total, f.root_mid), right_total)
	}
	return f.combine(left_total, right_total)
}

@[inline]
fn (f &Fiba[T]) subtree_min_ts(id i32, lvl int) i64 {
	if lvl == 0 {
		return f.l_ts(id, 0)
	}
	if id == f.ls_id(lvl) {
		return f.l_ts(f.ls_id(0), 0)
	}
	return f.i_sep_ts(id, 0)
}

@[inline]
fn (f &Fiba[T]) subtree_max_ts(id i32, lvl int) i64 {
	if lvl == 0 {
		return f.l_ts(id, f.l_n(id) - 1)
	}
	if id == f.rs_id(lvl) {
		r0 := f.rs_id(0)
		return f.l_ts(r0, f.l_n(r0) - 1)
	}
	return f.i_max_ts(id)
}

struct FibaRangeAcc[T] {
mut:
	has bool
	val T
}

fn (f &Fiba[T]) query_range_node(u i32, lvl int, start_ns i64, end_ns i64, mut acc FibaRangeAcc[T]) {
	if lvl == 0 {
		n := f.l_n(u)
		if n == 0 || f.l_ts(u, n - 1) < start_ns || f.l_ts(u, 0) >= end_ns {
			return
		}
		if f.l_ts(u, 0) >= start_ns && f.l_ts(u, n - 1) < end_ns {
			v := f.l_agg(u)
			acc.val = if acc.has { f.combine(acc.val, v) } else { v }
			acc.has = true
			return
		}
		for i := 0; i < n; i++ {
			t := f.l_ts(u, i)
			if t >= start_ns && t < end_ns {
				v := f.l_val(u, i)
				acc.val = if acc.has { f.combine(acc.val, v) } else { v }
				acc.has = true
			}
		}
		return
	}
	m := f.i_n(u)
	is_spine := lvl == f.height || u == f.ls_id(lvl) || u == f.rs_id(lvl)
	// Off-spine internal node completely contained in [start_ns, end_ns) uses O(1) subtree agg.
	if !is_spine && f.i_sep_ts(u, 0) >= start_ns && f.i_max_ts(u) < end_ns {
		v := f.i_agg(u)
		acc.val = if acc.has { f.combine(acc.val, v) } else { v }
		acc.has = true
		return
	}
	child_lvl := lvl - 1
	for j := 0; j < m; j++ {
		if j > 0 && f.i_sep_ts(u, j) >= end_ns {
			break
		}
		c := f.i_child(u, j)
		if f.subtree_max_ts(c, child_lvl) < start_ns {
			continue
		}
		if f.subtree_min_ts(c, child_lvl) >= end_ns {
			break
		}
		f.query_range_node(c, child_lvl, start_ns, end_ns, mut acc)
	}
}

// query_range returns the aggregate over all active entries with ts_ns in
// half-open [start_ns, end_ns) in O(log n) time without mutating f.
// Fails closed with err_invalid_input when start_ns >= end_ns or
// err_empty_window when no active entry lies in [start_ns, end_ns).
pub fn (f &Fiba[T]) query_range(start_ns i64, end_ns i64) !T {
	if !f.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized fiba')
	}
	if start_ns >= end_ns {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid fiba query range')
	}
	if f.len_val == 0 {
		return errors.new_literal(err_empty_window, .invalid_input, 'empty fiba')
	}
	mut acc := FibaRangeAcc[T]{}
	f.query_range_node(f.root_id, f.height, start_ns, end_ns, mut acc)
	if !acc.has {
		return errors.new_literal(err_empty_window, .invalid_input, 'no fiba entries in range')
	}
	return acc.val
}

// clear resets f to empty in O(1) while retaining all preallocated pools.
pub fn (mut f Fiba[T]) clear() {
	if !f.is_valid() {
		return
	}
	f.leaf_free_top = 0
	f.leaf_alloc_hi = 0
	f.int_free_top = 0
	f.int_alloc_hi = 0
	f.root_mid = T{}
	f.has_root_mid = false
	f.height = 0
	f.root_id = -1
	f.len_val = 0
}

// destroy releases all owned backing pools idempotently under -gc none.
pub fn (mut f Fiba[T]) destroy() {
	if f.initialized {
		f.leaf_val.destroy()
		f.leaf_agg.destroy()
		f.int_agg.destroy()
		f.left_spine_agg.destroy()
		f.right_spine_agg.destroy()
		unsafe {
			if f.leaf_ts.cap > 0 {
				f.leaf_ts.free()
			}
			if f.leaf_seq.cap > 0 {
				f.leaf_seq.free()
			}
			if f.leaf_n.cap > 0 {
				f.leaf_n.free()
			}
			if f.leaf_parent.cap > 0 {
				f.leaf_parent.free()
			}
			if f.leaf_pslot.cap > 0 {
				f.leaf_pslot.free()
			}
			if f.leaf_free.cap > 0 {
				f.leaf_free.free()
			}
			if f.int_child.cap > 0 {
				f.int_child.free()
			}
			if f.int_sep_ts.cap > 0 {
				f.int_sep_ts.free()
			}
			if f.int_sep_seq.cap > 0 {
				f.int_sep_seq.free()
			}
			if f.int_max_ts.cap > 0 {
				f.int_max_ts.free()
			}
			if f.int_max_seq.cap > 0 {
				f.int_max_seq.free()
			}
			if f.int_n.cap > 0 {
				f.int_n.free()
			}
			if f.int_parent.cap > 0 {
				f.int_parent.free()
			}
			if f.int_pslot.cap > 0 {
				f.int_pslot.free()
			}
			if f.int_free.cap > 0 {
				f.int_free.free()
			}
			if f.left_spine.cap > 0 {
				f.left_spine.free()
			}
			if f.right_spine.cap > 0 {
				f.right_spine.free()
			}
		}
		f.leaf_ts = []i64{}
		f.leaf_seq = []u64{}
		f.leaf_n = []u8{}
		f.leaf_parent = []i32{}
		f.leaf_pslot = []u8{}
		f.leaf_free = []i32{}
		f.int_child = []i32{}
		f.int_sep_ts = []i64{}
		f.int_sep_seq = []u64{}
		f.int_max_ts = []i64{}
		f.int_max_seq = []u64{}
		f.int_n = []u8{}
		f.int_parent = []i32{}
		f.int_pslot = []u8{}
		f.int_free = []i32{}
		f.left_spine = []i32{}
		f.right_spine = []i32{}
	}
	f.leaf_cap = 0
	f.leaf_free_top = 0
	f.leaf_alloc_hi = 0
	f.int_cap = 0
	f.int_free_top = 0
	f.int_alloc_hi = 0
	f.root_mid = T{}
	f.has_root_mid = false
	f.height = 0
	f.root_id = -1
	f.len_val = 0
	f.cap_val = 0
	f.next_seq = 1
	f.combine = unsafe { nil }
	f.initialized = false
}
