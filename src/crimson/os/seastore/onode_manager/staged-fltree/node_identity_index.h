// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <unordered_map>

#include "fwd.h"

namespace crimson::os::seastore::onode {

class Node;

/**
 * NodeIdentityIndex
 *
 * Per-tree, transaction-scoped map from leaf/internal laddr to the in-memory
 * Node wrapper already loaded for that transaction.
 *
 * Needed so a leaf-hint fast path and a later full tree descent share one
 * LeafNode for the same laddr within a transaction (avoid dual wrappers over
 * the same extent).
 *
 * Entries are raw Node* ; Nodes unregister themselves on destruction. The
 * Transaction* key is erased when its last registered node goes away.
 */
class NodeIdentityIndex {
 public:
  Ref<Node> find(Transaction &t, laddr_t addr) const {
    auto tit = by_txn.find(&t);
    if (tit == by_txn.end()) {
      return nullptr;
    }
    auto nit = tit->second.find(addr);
    if (nit == tit->second.end()) {
      return nullptr;
    }
    return nit->second;
  }

  void insert(Transaction &t, laddr_t addr, Node &node) {
    by_txn[&t][addr] = &node;
  }

  void erase(Transaction &t, laddr_t addr, Node *node) {
    auto tit = by_txn.find(&t);
    if (tit == by_txn.end()) {
      return;
    }
    auto nit = tit->second.find(addr);
    if (nit != tit->second.end() && nit->second == node) {
      tit->second.erase(nit);
    }
    if (tit->second.empty()) {
      by_txn.erase(tit);
    }
  }

 private:
  std::unordered_map<Transaction*, std::unordered_map<laddr_t, Node*>> by_txn;
};

}
