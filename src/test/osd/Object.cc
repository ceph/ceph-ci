// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
#include "include/interval_set.h"
#include "include/buffer.h"
#include <list>
#include <map>
#include <set>
#include <iostream>

#include "Object.h"

void ContDesc::encode(bufferlist &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(objnum, bl);
  encode(cursnap, bl);
  encode(seqnum, bl);
  encode(prefix, bl);
  encode(oid, bl);
  ENCODE_FINISH(bl);
}

void ContDesc::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(objnum, bl);
  decode(cursnap, bl);
  decode(seqnum, bl);
  decode(prefix, bl);
  decode(oid, bl);
  DECODE_FINISH(bl);
}

std::ostream &operator<<(std::ostream &out, const ContDesc &rhs)
{
  return out << "(ObjNum " << rhs.objnum
	     << " snap " << rhs.cursnap
	     << " seq_num " << rhs.seqnum
	     << ")";
}

void AppendGenerator::get_ranges_map(
  const ContDesc &cont, std::map<uint64_t, uint64_t> &out) {
  RandWrap rand(cont.seqnum);
  uint64_t pos = off;
  uint64_t limit = off + get_append_size(cont);
  while (pos < limit) {
    uint64_t segment_length = round_up(
      rand() % (max_append_size - min_append_size),
      alignment) + min_append_size;
    ceph_assert(segment_length >= min_append_size);
    if (segment_length + pos > limit) {
      segment_length = limit - pos;
    }
    if (alignment)
      ceph_assert(segment_length % alignment == 0);
    out.insert(std::pair<uint64_t, uint64_t>(pos, segment_length));
    pos += segment_length;
  }
}

void VarLenGenerator::get_ranges_map(
  const ContDesc &cont, std::map<uint64_t, uint64_t> &out) {
  RandWrap rand(cont.seqnum);
  uint64_t pos = 0;
  uint64_t limit = get_length(cont);
  bool include = false;
  while (pos < limit) {
    uint64_t segment_length = (rand() % (max_stride_size - min_stride_size)) + min_stride_size;
    ceph_assert(segment_length < max_stride_size);
    ceph_assert(segment_length >= min_stride_size);
    if (segment_length + pos > limit) {
      segment_length = limit - pos;
    }
    if (include) {
      out.insert(std::pair<uint64_t, uint64_t>(pos, segment_length));
      include = false;
    } else {
      include = true;
    }
    pos += segment_length;
  }
}

void VectorGenerator::clear_extents(uint64_t off, uint64_t end) {
  auto i = extents.lower_bound(off);
  if (i != extents.begin()) {
    auto before = std::prev(i);
    Extent extent = before->second;
    if (extent.end > off) {
      before->second.end = off;
      if (extent.end > end) {
	extents.emplace(end, extent);
      }
    }
  }
  while (i != extents.end() && i->first < end) {
    if (i->second.end > end) {
      extents.emplace(end, i->second);
    }
    i = extents.erase(i);
  }
}

void VectorGenerator::set_extent(uint64_t off, const Extent &extent) {
  clear_extents(off, extent.end);
  extents.emplace(off, extent);
}

bufferlist VectorGenerator::gen_data(unsigned seed, uint64_t len) {
  RandWrap rand(seed);
  bufferptr data = buffer::create(len);
  for (uint64_t i = 0; i < len; ++i) {
    data[i] = rand();
  }
  bufferlist bl;
  bl.push_back(std::move(data));
  return bl;
}

void VectorGenerator::write(
  uint64_t off, uint64_t len, unsigned seed, uint64_t unit) {
  if (off + len > size) {
    truncate(off + len);
  }
  if (len > 0) {
    set_extent(off, Extent{off + len, false, seed, off, unit});
  }
}

void VectorGenerator::zero(uint64_t off, uint64_t len) {
  if (off >= size) {
    return;
  }
  if (off + len >= size) {
    truncate(off);
  } else {
    set_extent(off, Extent{off + len, true, 0, 0, 0});
  }
}

void VectorGenerator::truncate(uint64_t new_size) {
  if (new_size > size) {
    // the layers below may have data here, if this vector made the object
    // smaller before
    set_extent(size, Extent{new_size, true, 0, 0, 0});
  } else {
    clear_extents(new_size, size);
  }
  size = new_size;
}

void VectorGenerator::get_ranges_map(
  const ContDesc &cont, std::map<uint64_t, uint64_t> &out) {
  for (auto &[off, extent] : extents) {
    out[off] = extent.end - off;
  }
}

void VectorGenerator::iterator_impl::load() {
  zero = true;
  current = 0;
  auto i = gen->extents.upper_bound(pos);
  next_load = i == gen->extents.end() ?
    std::numeric_limits<uint64_t>::max() : i->first;
  if (i == gen->extents.begin()) {
    return;
  }
  const Extent &extent = std::prev(i)->second;
  if (extent.end <= pos) {
    return;
  }
  next_load = extent.end;
  if (!extent.zero) {
    zero = false;
    uint64_t done = (pos - extent.origin) % extent.unit;
    next_load = std::min(next_load, pos + extent.unit - done);
    rand.seed(extent.seed);
    rand.discard(done);
    current = rand();
  }
}

void ObjectDesc::iterator::adjust_stack() {
  while (!stack.empty() && pos >= stack.top().second.next) {
    ceph_assert(pos == stack.top().second.next);
    size = stack.top().second.size;
    current = stack.top().first;
    stack.pop();
  }

  if (stack.empty()) {
    cur_valid_till = std::numeric_limits<uint64_t>::max();
  } else {
    cur_valid_till = stack.top().second.next;
  }

  while (current != layers.end() && !current->covers(pos)) {
    uint64_t next = current->next(pos);
    if (next < cur_valid_till) {
      stack.emplace(current, StackState{next, size});
      cur_valid_till = next;
    }

    ++current;
  }

  if (current == layers.end()) {
    size = 0;
  } else {
    current->iter.seek(pos);
    size = std::min(size, current->get_size());
    cur_valid_till = std::min(
      current->valid_till(pos),
      cur_valid_till);
  }
}

const ContDesc &ObjectDesc::most_recent() {
  return layers.begin()->second;
}

void ObjectDesc::update(ContentsGenerator *gen, const ContDesc &next) {
  layers.push_front(std::pair<std::shared_ptr<ContentsGenerator>, ContDesc>(std::shared_ptr<ContentsGenerator>(gen), next));
  return;
}

bufferlist ObjectDesc::content(uint64_t off, uint64_t len) {
  bufferlist bl;
  if (has_contents()) {
    iterator i = begin();
    i.seek(off);
    bl = i.gen_bl_advance(len);
    bl.rebuild();
  } else {
    bl.append_zero(len);
  }
  return bl;
}

bool ObjectDesc::check(bufferlist &to_check,
		       const std::pair<uint64_t, uint64_t>& offlen) {
  iterator objiter = begin();
  const auto [offset, size] = offlen;
  objiter.seek(offset);
  std::cout << "seeking to " << offset << std::endl;
  uint64_t error_at = 0;
  if (!objiter.check_bl_advance(to_check, &error_at)) {
    std::cout << "incorrect buffer at pos " << error_at << std::endl;
    return false;
  }

  if (to_check.length() < size) {
    std::cout << "only read " << to_check.length()
	      << " out of size " << size << std::endl;
    return false;
  }
  return true;
}

bool ObjectDesc::check_sparse(const std::map<uint64_t, uint64_t>& extents,
			      bufferlist &to_check,
			      const std::pair<uint64_t, uint64_t>& offlen)
{
  const auto [offset_to_skip, length] = offlen;
  uint64_t pos = offset_to_skip;
  uint64_t off = 0;
  auto objiter = begin();
  objiter.seek(pos);
  for (auto &&extiter : extents) {
    // verify hole
    {
      bufferlist bl;
      bl.append_zero(extiter.first - pos);
      uint64_t error_at = 0;
      if (!objiter.check_bl_advance(bl, &error_at)) {
	std::cout << "sparse read omitted non-zero data at "
		  << error_at << std::endl;
	return false;
      }
    }

    ceph_assert(off <= to_check.length());
    pos = extiter.first;
    objiter.seek(pos);

    {
      bufferlist bl;
      bl.substr_of(
	to_check,
	off,
	std::min(to_check.length() - off, extiter.second));
      uint64_t error_at = 0;
      if (!objiter.check_bl_advance(bl, &error_at)) {
	std::cout << "incorrect buffer at pos " << error_at << std::endl;
	return false;
      }
      off += extiter.second;
      pos += extiter.second;
    }

    if (pos < extiter.first + extiter.second) {
      std::cout << "reached end of iterator first" << std::endl;
      return false;
    }
  }

  // final hole
  bufferlist bl;
  uint64_t end = std::min(size(), offset_to_skip + length);
  bl.append_zero(end > pos ? end - pos : 0);
  uint64_t error_at;
  if (!objiter.check_bl_advance(bl, &error_at)) {
    std::cout << "sparse read omitted non-zero data at "
	      << error_at << std::endl;
    return false;
  }
  return true;
}
