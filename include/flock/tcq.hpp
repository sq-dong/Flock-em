// Thread Combining Queue — MCS-like leader/follower with true handoff (§4.2)
#pragma once

#include "common.hpp"

#include <infiniband/verbs.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

namespace flock {

// Park while waiting on another thread's store (e.g. MCS next link).
// Tight cpu_relax under 23×32 oversubscription starves the enqueuer that
// must publish last->next, livelocking swing_or_next (o=1 + coalesce).
inline void tcq_wait_park(uint64_t spins) {
  if (spins < 64) {
    cpu_relax();
    return;
  }
  if (spins < 256) {
    std::this_thread::yield();
    return;
  }
  std::this_thread::sleep_for(
      std::chrono::microseconds(spins < 1024 ? 20 : 100));
}

// Hot atomics touched by different threads live on separate cache lines to
// avoid false sharing on the TCQ leader/follower handshake.
struct alignas(kCacheLine) TcqNode {
  alignas(kCacheLine) std::atomic<TcqNode*> next{nullptr};

  const void*  payload     = nullptr;
  uint32_t     payload_len = 0;
  uint16_t     thread_id   = 0;
  uint16_t     rpc_id      = 0;
  uint32_t     seq_id      = 0;

  ibv_send_wr* mem_wr = nullptr;
  enum class Kind : uint8_t { Rpc, Memory } kind = Kind::Rpc;

  alignas(kCacheLine) std::atomic<bool> copy_done{false};
  std::atomic<bool> slot_ready{false};
  char*             slot_ptr = nullptr;
  uint32_t          slot_off = 0;

  alignas(kCacheLine) std::atomic<bool> done{false};
  // §4.2 true handoff: previous leader promotes this node as new leader
  std::atomic<bool> promote_leader{false};

  alignas(kCacheLine) std::atomic<bool> resp_ready{false};
  void*             resp_buf = nullptr;
  uint32_t          resp_len = 0;
  uint32_t          resp_cap = 0;
};

class alignas(kCacheLine) ThreadCombiningQueue {
public:
  bool enqueue(TcqNode* self) {
    self->next.store(nullptr, std::memory_order_relaxed);
    self->copy_done.store(false, std::memory_order_relaxed);
    self->slot_ready.store(false, std::memory_order_relaxed);
    self->done.store(false, std::memory_order_relaxed);
    self->promote_leader.store(false, std::memory_order_relaxed);
    TcqNode* prev = tail_.exchange(self, std::memory_order_acq_rel);
    if (prev == nullptr)
      return true;
    prev->next.store(self, std::memory_order_release);
    return false;
  }

  TcqNode* swing_or_next(TcqNode* last) {
    TcqNode* expected = last;
    if (tail_.compare_exchange_strong(expected, nullptr,
                                      std::memory_order_acq_rel,
                                      std::memory_order_acquire)) {
      return nullptr;
    }
    // CAS failed ⇒ another thread exchanged onto tail after `last` but may
    // not have stored last->next yet. Must not busy-spin: that thread needs
    // a core to publish the link.
    TcqNode* n = nullptr;
    uint64_t spins = 0;
    while ((n = last->next.load(std::memory_order_acquire)) == nullptr)
      tcq_wait_park(spins++);
    return n;
  }

  void reset() { tail_.store(nullptr, std::memory_order_relaxed); }

private:
  // Own a full line: QpEndpoint used to place credit state immediately after.
  alignas(kCacheLine) std::atomic<TcqNode*> tail_{nullptr};
};

} // namespace flock
