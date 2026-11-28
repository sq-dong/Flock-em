// Symbiotic send-recv scheduling (§5)
#pragma once

#include "common.hpp"
#include "msg.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <numeric>
#include <vector>

namespace flock {

// Per-QP credit + contention state (sender view).
// credits (resp path write) and active (sched write / send read) each own a
// cache line — they used to sit adjacent to TCQ tail_ and each other.
struct alignas(kCacheLine) QpCreditState {
  alignas(kCacheLine) std::atomic<int32_t> credits{0};
  alignas(kCacheLine) std::atomic<bool>    active{true};
  // Coalescing samples since last renew (for median)
  alignas(kCacheLine) uint32_t             samples[64]{};
  uint32_t             n_samples = 0;
  uint32_t             sample_i  = 0;
  std::mutex           sample_mu;

  void record_coalesce(uint32_t degree) {
    std::lock_guard<std::mutex> g(sample_mu);
    samples[sample_i % 64] = degree;
    sample_i++;
    if (n_samples < 64) n_samples++;
  }

  uint32_t median_coalesce() {
    std::lock_guard<std::mutex> g(sample_mu);
    if (n_samples == 0) return 1;
    uint32_t tmp[64];
    std::memcpy(tmp, samples, n_samples * sizeof(uint32_t));
    std::nth_element(tmp, tmp + n_samples / 2, tmp + n_samples);
    return tmp[n_samples / 2];
  }

  void clear_samples() {
    std::lock_guard<std::mutex> g(sample_mu);
    n_samples = 0;
    sample_i  = 0;
  }
};

// Receiver-side: utilization Ui,j and QP redistribution (§5.1, Eq. 1).
// One SenderUtil per client in a dense array — pad to a full cache line so
// note_activity on client i does not bounce client i±1's line.
struct alignas(kCacheLine) SenderUtil {
  // Atomic: request-path note_activity must not take the shared sched mutex
  // (23 clients × dispatcher shards would serialize all RPCs).
  std::atomic<uint64_t> util_sum{0};
  std::atomic<uint32_t> n_active{1};
  uint32_t n_qps = 1; // local QP pool size (clamp for Eq. 1)
  std::atomic<uint32_t> cold_ticks{0};
  std::atomic<bool> functioning{true};
  std::atomic<bool> registered{false};
};
static_assert(sizeof(SenderUtil) % kCacheLine == 0,
              "SenderUtil must be cache-line sized to avoid array FS");

class QpScheduler {
public:
  explicit QpScheduler(uint32_t max_aqp = kMaxActiveQPs) : max_aqp_(max_aqp) {}

  void register_sender(uint32_t sender_id, uint32_t n_qps) {
    std::lock_guard<std::mutex> g(mu_);
    if (sender_id >= kMaxClients) return;
    auto& s = senders_[sender_id];
    s.util_sum.store(0, std::memory_order_relaxed);
    s.n_qps = std::max(1u, n_qps);
    s.cold_ticks.store(0, std::memory_order_relaxed);
    s.registered.store(true, std::memory_order_release);
    s.functioning.store(true, std::memory_order_relaxed);
    // New client gets a fair share of AQP, capped by its local QP count.
    uint32_t func = 0;
    for (auto& x : senders_)
      if (x.registered.load(std::memory_order_relaxed) &&
          x.functioning.load(std::memory_order_relaxed))
        ++func;
    uint32_t share = (func > 0) ? std::max(1u, max_aqp_ / func) : n_qps;
    s.n_active.store(std::min(s.n_qps, share), std::memory_order_release);
  }

  void unregister_sender(uint32_t sender_id) {
    std::lock_guard<std::mutex> g(mu_);
    if (sender_id >= kMaxClients) return;
    auto& s = senders_[sender_id];
    s.registered.store(false, std::memory_order_release);
    s.functioning.store(false, std::memory_order_relaxed);
    s.n_active.store(0, std::memory_order_relaxed);
    s.util_sum.store(0, std::memory_order_relaxed);
    s.cold_ticks.store(0, std::memory_order_relaxed);
  }

  // Request-path activity (piggyback credits often skip IMM renews).
  // Lock-free: shared across all connections' dispatcher shards.
  void note_activity(uint32_t sender_id, uint32_t coalesce_degree) {
    if (sender_id >= kMaxClients) return;
    auto& s = senders_[sender_id];
    if (!s.registered.load(std::memory_order_acquire)) return;
    s.util_sum.fetch_add(std::max(1u, coalesce_degree),
                         std::memory_order_relaxed);
    s.functioning.store(true, std::memory_order_relaxed);
    s.cold_ticks.store(0, std::memory_order_relaxed);
  }

  // On credit renew: accumulate Ui,j and decide grant.
  // Returns credits to grant (0 ⇒ deactivate this QP). Also writes *out_active
  // so callers avoid a second active_qps() lock.
  uint32_t on_credit_renew(uint32_t sender_id, uint32_t qp_id,
                           uint32_t coalesce_median, uint32_t wanted,
                           uint32_t* out_active = nullptr) {
    std::lock_guard<std::mutex> g(mu_);
    if (sender_id >= kMaxClients) {
      if (out_active) *out_active = 1;
      return 0;
    }
    auto& s = senders_[sender_id];
    if (!s.registered.load(std::memory_order_relaxed)) {
      if (out_active) *out_active = 0;
      return 0;
    }
    s.util_sum.fetch_add(coalesce_median, std::memory_order_relaxed);
    s.functioning.store(true, std::memory_order_relaxed);
    s.cold_ticks.store(0, std::memory_order_relaxed);
    const uint32_t active = s.n_active.load(std::memory_order_relaxed);
    if (out_active) *out_active = active;
    // Active QPs receive credits; inactive get 0
    if (qp_id < active)
      return wanted;
    return 0;
  }

  // §5.1 Eq. 1 target, applied soft-grow-only.
  // Hard/hysteretic shrink under single-host 23-way fan-in deactivates QPs
  // that still have o=1 in-flight work and livelocks fig6 (t16+/t48). Paper
  // machines isolate clients; we keep fair share and only grow into free AQP.
  void redistribute() {
    std::lock_guard<std::mutex> g(mu_);
    uint64_t total = 0;
    uint32_t n_reg = 0;
    uint64_t sum_active = 0;
    for (auto& x : senders_) {
      if (!x.registered.load(std::memory_order_relaxed)) continue;
      ++n_reg;
      total += x.util_sum.load(std::memory_order_relaxed);
      sum_active += x.n_active.load(std::memory_order_relaxed);
    }
    if (n_reg == 0) return;

    for (size_t i = 0; i < senders_.size(); ++i) {
      auto& s = senders_[i];
      if (!s.registered.load(std::memory_order_relaxed)) {
        s.n_active.store(0, std::memory_order_relaxed);
        s.util_sum.store(0, std::memory_order_relaxed);
        continue;
      }
      s.functioning.store(true, std::memory_order_relaxed);
      uint32_t cur = s.n_active.load(std::memory_order_relaxed);
      uint32_t want = cur;
      const uint64_t u = s.util_sum.exchange(0, std::memory_order_relaxed);
      if (u > 0 && total > 0) {
        want = std::max(
            1u, static_cast<uint32_t>(max_aqp_ * u / total));
        want = std::min(want, s.n_qps);
      }
      // Grow one QP at a time when headroom remains under MAX_AQP.
      if (want > cur && sum_active < max_aqp_ && cur < s.n_qps) {
        ++cur;
        ++sum_active;
        s.n_active.store(cur, std::memory_order_release);
      }
      s.cold_ticks.store(0, std::memory_order_relaxed);
    }
  }

  uint32_t active_qps(uint32_t sender_id) const {
    if (sender_id >= kMaxClients) return 1;
    return senders_[sender_id].n_active.load(std::memory_order_acquire);
  }

private:
  uint32_t max_aqp_;
  mutable std::mutex mu_;
  // Fixed array: SenderUtil has atomics (not movable) — no vector resize.
  std::array<SenderUtil, kMaxClients> senders_{};
};

// Sender-side thread → QP mapping (Algorithm 1, §5.2)
struct ThreadStat {
  uint16_t tid = 0;
  uint64_t median_req_size = 0;
  uint64_t n_reqs = 0;
  uint64_t total_bytes = 0;
};

// Map threads onto the given active QP id list (not raw 0..N-1 indices).
inline std::vector<uint32_t>
map_threads_to_qps(std::vector<ThreadStat> threads,
                   const std::vector<uint32_t>& active_qp_ids) {
  // Largest first onto lowest active QP ids. Eq.1 keeps QPs [0, n_active)
  // and shrinks from the high end — putting large threads on high ids made
  // them thrash onto freshly-inactivated QPs every tick (23×32 livelock).
  std::sort(threads.begin(), threads.end(),
            [](const ThreadStat& a, const ThreadStat& b) {
              if (a.median_req_size != b.median_req_size)
                return a.median_req_size > b.median_req_size;
              return a.tid < b.tid;
            });

  std::vector<uint32_t> ids = active_qp_ids;
  if (ids.empty()) ids.push_back(0);
  std::sort(ids.begin(), ids.end());
  const uint32_t n_active = static_cast<uint32_t>(ids.size());

  uint64_t total_bytes = 0;
  for (auto& t : threads) total_bytes += t.total_bytes;
  uint64_t quota = total_bytes / n_active;
  if (quota == 0) quota = 1;

  std::vector<uint32_t> tq_map(kMaxThreads, ids[0]);
  uint32_t slot = 0;
  uint64_t qp_load = 0;
  for (auto& t : threads) {
    qp_load += t.total_bytes;
    if (t.tid < kMaxThreads)
      tq_map[t.tid] = ids[std::min(slot, n_active - 1)];
    if (qp_load >= quota && slot + 1 < n_active) {
      ++slot;
      qp_load = 0;
    }
  }
  return tq_map;
}

} // namespace flock
