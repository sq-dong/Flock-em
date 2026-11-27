// Symbiotic send-recv scheduling (§5)
#pragma once

#include "common.hpp"
#include "msg.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <numeric>
#include <vector>

namespace flock {

// Per-QP credit + contention state (sender view)
struct QpCreditState {
  std::atomic<int32_t> credits{0};
  std::atomic<bool>    active{true};
  // Coalescing samples since last renew (for median)
  uint32_t             samples[64]{};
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

// Receiver-side: utilization Ui,j and QP redistribution (§5.1, Eq. 1)
struct SenderUtil {
  uint64_t util_sum = 0; // Σ coalescing degrees in renewals since last redistrib
  uint32_t n_active = 1;
  uint32_t n_qps = 1; // local QP pool size (clamp for Eq. 1)
  bool     functioning = true;
};

class QpScheduler {
public:
  explicit QpScheduler(uint32_t max_aqp = kMaxActiveQPs) : max_aqp_(max_aqp) {}

  void register_sender(uint32_t sender_id, uint32_t n_qps) {
    std::lock_guard<std::mutex> g(mu_);
    if (sender_id >= senders_.size())
      senders_.resize(sender_id + 1);
    senders_[sender_id] = SenderUtil{};
    senders_[sender_id].n_qps = std::max(1u, n_qps);
    // New client gets a fair share of AQP, capped by its local QP count.
    uint32_t func = 0;
    for (auto& s : senders_)
      if (s.functioning) ++func;
    uint32_t share = (func > 0) ? std::max(1u, max_aqp_ / func) : n_qps;
    senders_[sender_id].n_active =
        std::min(senders_[sender_id].n_qps, share);
  }

  // On credit renew: accumulate Ui,j and decide grant
  // Returns credits to grant (0 ⇒ deactivate this QP)
  uint32_t on_credit_renew(uint32_t sender_id, uint32_t qp_id,
                           uint32_t coalesce_median, uint32_t wanted) {
    std::lock_guard<std::mutex> g(mu_);
    if (sender_id >= senders_.size()) return 0;
    auto& s = senders_[sender_id];
    s.util_sum += coalesce_median;
    s.functioning = true;
    // Active QPs receive credits; inactive get 0
    if (qp_id < s.n_active)
      return wanted;
    return 0;
  }

  // §5.1 Eq. 1: AQP_i = MAX_AQP * U_i / Σ U_k (grow and shrink).
  // Dormant senders keep 1 QP. Inactive QPs get grant=0 on renew; clients
  // migrate via pick_qp / leader inactive-escape.
  void redistribute() {
    std::lock_guard<std::mutex> g(mu_);
    if (senders_.empty()) return;
    uint64_t total = 0;
    for (auto& x : senders_) total += x.util_sum;

    std::vector<uint32_t> want(senders_.size(), 1);
    for (size_t i = 0; i < senders_.size(); ++i) {
      auto& s = senders_[i];
      if (s.util_sum == 0 || total == 0) {
        s.functioning = (s.util_sum != 0);
        want[i] = 1; // dormant / cold: one QP for future traffic
      } else {
        s.functioning = true;
        uint32_t w = std::max(
            1u, static_cast<uint32_t>(max_aqp_ * s.util_sum / total));
        want[i] = std::min(w, s.n_qps);
      }
    }

    // Keep Σ AQP_i ≤ MAX_AQP (trim largest shares first, never below 1).
    uint64_t sum = 0;
    for (uint32_t w : want) sum += w;
    while (sum > max_aqp_) {
      size_t bi = 0;
      uint32_t bm = 0;
      for (size_t i = 0; i < want.size(); ++i) {
        if (want[i] > bm) {
          bm = want[i];
          bi = i;
        }
      }
      if (bm <= 1) break;
      --want[bi];
      --sum;
    }

    for (size_t i = 0; i < senders_.size(); ++i) {
      senders_[i].n_active = want[i];
      senders_[i].util_sum = 0;
    }
  }

  uint32_t active_qps(uint32_t sender_id) const {
    std::lock_guard<std::mutex> g(mu_);
    if (sender_id >= senders_.size()) return 1;
    return senders_[sender_id].n_active;
  }

private:
  uint32_t max_aqp_;
  mutable std::mutex mu_;
  std::vector<SenderUtil> senders_;
};

// Sender-side thread → QP mapping (Algorithm 1, §5.2)
struct ThreadStat {
  uint16_t tid = 0;
  uint64_t median_req_size = 0;
  uint64_t n_reqs = 0;
  uint64_t total_bytes = 0;
};

inline std::vector<uint32_t>
map_threads_to_qps(std::vector<ThreadStat> threads, uint32_t n_active_qps) {
  // Sort by median request size, then by #requests
  std::sort(threads.begin(), threads.end(),
            [](const ThreadStat& a, const ThreadStat& b) {
              if (a.median_req_size != b.median_req_size)
                return a.median_req_size < b.median_req_size;
              return a.n_reqs > b.n_reqs;
            });

  uint64_t total_bytes = 0;
  for (auto& t : threads) total_bytes += t.total_bytes;
  if (n_active_qps == 0) n_active_qps = 1;
  uint64_t quota = total_bytes / n_active_qps;
  if (quota == 0) quota = 1;

  std::vector<uint32_t> tq_map(kMaxThreads, 0);
  uint32_t qp_id = 0;
  uint64_t qp_load = 0;
  for (auto& t : threads) {
    qp_load += t.total_bytes;
    if (t.tid < kMaxThreads)
      tq_map[t.tid] = std::min(qp_id, n_active_qps - 1);
    if (qp_load >= quota && qp_id + 1 < n_active_qps) {
      ++qp_id;
      qp_load = 0;
    }
  }
  return tq_map;
}

} // namespace flock
