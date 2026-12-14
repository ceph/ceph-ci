// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#include <string>
#include <vector>

#include "crimson/common/log.h"
#include "crimson/os/seastore/seastore_types.h"
#include "log_node.h"

namespace crimson::os::seastore::log_manager{

void delta_t::replay(LogKVNodeLayout &l) {
  if (op == op_t::APPEND) {
    l._append(key, val);
    return;
  } else if (op == op_t::ADD_PREV) {
    l.set_prev_node(prev);
  } else if (op == op_t::ADD_DUP_ADDR) {
    l.set_dup_head(prev);
  } else if (op == op_t::INIT) {
    l.set_last_pos(0); 
    l.set_size(0);
    l.set_prev_node(L_ADDR_NULL);
    l.set_reserved_len(0);
    l.set_reserved_size(0);
    l.init_bitmap();
  } else if (op == op_t::REMOVE) {
    d_bitmap_t bitmap;
    auto biter = val.cbegin();
    ceph::decode(bitmap, biter);
    l._set_d_bitmap(bitmap);
  } else if (op == op_t::OVERWRITE) {
    l._overwrite(key, val);
  }
}

void LogNode::append_multi_block_kv(Transaction &t, const std::string &key,
  const ceph::bufferlist &val, const uint16_t idx) {
  assert(!maybe_get_delta_buffer());
  _append_multi_block_kv(key, val, idx);
}

void LogNode::append_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val) {
  auto p = maybe_get_delta_buffer();
  if (p) {
    journal_append(key, val, p);
    return;
  }
  append(key, val);

}

void LogNode::overwrite_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val) {
  auto p = maybe_get_delta_buffer();
  if (p) {
    int gap = ow_gap_from_last_entry(key.size(), val.length());
    journal_overwrite(key, val, p);
    if (gap > 0) {
      reserved_len += gap;
    }
    return;
  }
  overwrite(key, val);
}

void LogNode::set_prev_addr(laddr_t l) {
  auto p = maybe_get_delta_buffer();
  if (p) {
    journal_append_prev_addr(l, p);
    return;
  }
  set_prev_node(l);
}

void LogNode::set_dup_head_addr(laddr_t l) {
  auto p = maybe_get_delta_buffer();
  if (p) {
    journal_append_dup_head_addr(l, p);
    return;
  }
  set_dup_head(l);
}

void LogNode::set_init_vars() {
  auto p = maybe_get_delta_buffer();
  if (p) {
    journal_append_init(p);
    return;
  }
  init_vars();
}

void LogNode::append_remove(ceph::bufferlist bl) {
  auto p = maybe_get_delta_buffer();
  if (p) {
    journal_append_remove(p, bl);
    return;
  }
  d_bitmap_t bitmap;
  auto biter = bl.cbegin();
  decode(bitmap, biter);
  _set_d_bitmap(bitmap);
}

bool LogNode::is_removable() {
  return get_live_bitmap().is_all_set(get_view_size());
}

void LogNode::set_cur_bitmap(uint32_t begin, uint32_t end) {
  d_bitmap_t bitmap = get_live_bitmap();
  bitmap.set_bitmap_range(begin, end);
  bufferlist bl;
  encode(bitmap, bl);
  append_remove(bl);
}

void LogNode::set_bitmap(d_bitmap_t map) {
  bufferlist bl;
  encode(map, bl);
  append_remove(bl);
}

d_bitmap_t LogNode::get_live_bitmap() const {
  d_bitmap_t bitmap = get_d_bitmap();
  if (auto p = maybe_get_delta_buffer()) {
    if (auto d = p->get_latest_bitmap_delta()) {
      if (d->op == delta_t::op_t::INIT) {
	return d_bitmap_t();
      }
      auto it = d->val.cbegin();
      decode(bitmap, it);
    }
  }
  return bitmap;
}

void LogNode::list(const std::optional<std::string> &first,
  const std::optional<std::string> &last,
  std::map<std::string, bufferlist> &kvs) {
  std::string_view s = first ? std::string_view(*first) : std::string_view{""};
  std::string_view e = last ? std::string_view(*last) : std::string_view{};
  for_each_live_entry([&](const auto& ent, uint32_t index) -> bool {
    const auto k = ent.get_key();
    if (k >= s && (!last || k <= e)) {
      if (ent.get_chunk_idx() == 0) {
	// This is not multi block kv pair
	kvs[k] = ent.get_val();
      } else {
	bufferlist head = ent.get_val();
	auto it = kvs.find(k);
	if (it != kvs.end()) {
	  head.claim_append(kvs[k]);
	}
	kvs[k] = std::move(head);
      }
    }
    return false;
  });
}

LogNode::get_value_ret LogNode::get_value(const std::string &key, copy_t c)
{
  bufferlist bl;
  bool found = false;
  for_each_live_entry([&](const auto& ent, uint32_t index) -> bool {
    const auto k = ent.get_key_view();
    if (k == key) {
      if (c == copy_t::SHALLOW) {
	bl = ent.get_val_shallow();
      } else {
	bl = ent.get_val();
      }
      found = true;
      /* If key is time-series log,
       * duplicate does not exist. In this case, return latest one */
      if (is_log_key(k)) {
	found = true;
	return true;
      }
    }
    return false;
  });
  if (bl.length() > 0 || found) {
    return get_value_ret(
      interruptible::ready_future_marker{},
      std::move(bl));
  }

  return get_value_ret(
    interruptible::ready_future_marker{},
    std::nullopt);
}

bool LogNode::remove_entry(std::string_view key)
{
  std::vector<uint32_t> indexes;
  for_each_view_entry([&](const auto &ent, uint32_t index) {
    // Duplicate keys may exist if the old entry was removed.
    if (ent.get_key_view() == key) {
      indexes.push_back(index);
    }
    return false;
  });
  // key may point into this node's delta_buffer, so change the node only
  // after the scan
  remove_entries_at(indexes);
  return !indexes.empty();
}

void LogNode::remove_last_entry()
{
  // the view counts the appends journaled in this transaction
  const uint32_t size = get_view_size();
  assert(size > 0);
  set_cur_bitmap(size - 1, size - 1);
}

bool LogNode::log_less_than(std::string_view str) const
{
  if (get_view_size() == 0) {
    return false;
  }
  // the live log keys of a node are in order, so a live last key is enough
  d_bitmap_t bitmap = get_live_bitmap();
  if (!has_pending_entries()) {
    std::string_view last_key = iter_rbegin()->get_key_view();
    if (!bitmap.is_set(get_size() - 1) && is_log_key(last_key)) {
      return last_key < str;
    }
  }
  bool all_less = false;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    std::string_view key = ent.get_key_view();
    if (!is_log_key(key)) {
      return false;
    }
    all_less = key < str;
    return !all_less;
  });
  return all_less;
}

bool LogNode::log_has_larger_than(std::string_view str) const
{
  // return true if the first live log entry > str
  bool larger = false;
  for_each_live_entry([&](const auto &ent, uint32_t index) -> bool {
    std::string_view key = ent.get_key_view();
    if (!is_log_key(key)) {
      return false;
    }
    larger = key > str;
    return true;
  });
  return larger;
}

bool LogNode::can_ow()
{
  // The newest entry of the view must be a live _fastinfo: overwriting a
  // removed one would leave the new entry removed.
  const uint32_t size = get_view_size();
  if (size == 0 || get_live_bitmap().is_set(size - 1)) {
    return false;
  }
  if (!has_pending_entries()) {
    return is_ow_key(get_last_key());
  }
  auto entries = get_view_entries();
  return is_ow_key(std::string(entries.back().get_key_view()));
}

int LogKVNodeLayout::_ow_gap_from_last_entry(const size_t key, const size_t val)
{
  iterator iter(this, get_last_pos());
  auto last = iter->get_node_key();
  assert(iter->get_key() == get_ow_key());
  return get_entry_size(key, val) 
    - get_entry_size(last.key_len, last.val_len);
}

void LogKVNodeLayout::journal_append_remove(
  delta_buffer_t *recorder, 
  ceph::bufferlist bl) {
  recorder->insert_remove(bl);
}

bool LogNode::expect_overflow(const std::string &key,
  size_t vsize, bool can_ow) {
  size_t ksize = key.size();
  if (can_ow) { 
    // Reserve only the additional space required by the overwrite.
    int gap = ow_gap_from_last_entry(ksize, vsize);
    return gap > 0 &&
      free_space() < static_cast<size_t>(gap) + reserved_len;
  } else if (get_size() + reserved_size + 1 > d_bitmap_t::MAX_ENTRY) {
    return true;
  } else if (is_ow_key(key) && !can_ow) {
    // guess there is enough space to store further entry in this node.
    // this makes sure that the last entry of this node is non-ow entry,
    // leading to reducing garbage collection for _fastinfo
    size_t next_expected_size = get_entry_size(ksize, vsize) + reserved_len;
    return free_space() < 
      get_entry_size(ksize, vsize) + reserved_len + next_expected_size;
  }
  return free_space() < get_entry_size(ksize, vsize) + reserved_len;
}

int LogNode::ow_gap_from_last_entry(const size_t key, const size_t val) {
  if (!has_pending_entries()) {
    return _ow_gap_from_last_entry(key, val);
  }
  // the entry to overwrite is the newest entry of the view
  auto entries = get_view_entries();
  assert(!entries.empty());
  const auto &last = entries.back();
  assert(is_ow_key(std::string(last.get_key_view())));
  return static_cast<int>(get_entry_size(key, val)) -
    static_cast<int>(get_entry_size(last.get_key_view().size(),
                                    last.get_val_length()));
}

LogNode::range_t LogNode::has_between(const std::optional<std::string>& start,
  const std::optional<std::string>& end) {
  assert(start);
  if (get_view_size() == 0) {
    return range_t::NO_BETWEEN;
  }
  std::string_view s(*start);
  auto in_range = [&](std::string_view k) {
    return k >= s && (!end || k <= std::string_view(*end));
  };
  
  // The newest entry is the one the loop below reaches last, so test it up
  // front: trimming the most recent keys is the common case and this answers
  // it without a scan.
  if (!has_pending_entries() && in_range(get_last_key())) {
    return range_t::HAS_BETWEEN;
  }
  bool found = false;
  for_each_view_entry([&](const auto &ent, uint32_t) {
    found = in_range(ent.get_key_view());
    return found;
  });
  return found ? range_t::HAS_BETWEEN : range_t::NO_BETWEEN;
}

}
