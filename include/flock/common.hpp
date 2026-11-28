// Copyright (c) Flock reproduction — SOSP'21 design
#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

namespace flock {

// Paper defaults (§5.1, §7, §8.1)
// Paper default C=32. Slightly higher headroom helps o=1 × many threads on
 // a shared QP before piggyback/renew refill catches up.
constexpr uint32_t kDefaultCredits        = 64;
constexpr uint32_t kMaxActiveQPs          = 256;
constexpr uint32_t kMaxCoalesce           = 16;
constexpr uint32_t kSelectiveSignalPeriod = 16;
// 4MiB fits hugepage budget (2MB pages × ~2k): 23×8QP×2rings×2pages ≈ 736
// pages. Larger rings exhaust HugePages and stall connect under fan-in.
constexpr uint32_t kRingBufSize           = 4u << 20;
constexpr uint32_t kMaxPayload            = 4096;
constexpr uint32_t kMaxThreads            = 128;
constexpr uint32_t kMaxHandlers           = 256;
constexpr uint32_t kMaxQPsPerConn         = 64;
constexpr uint32_t kQPDepth               = 512;
constexpr uint32_t kSchedIntervalUs       = 50000; // 50ms Alg.1 / Eq.1 tick
constexpr uint32_t kInlineThresh          = 64;   // paper payload threshold
// WQE inline budget (§7): single 64B RPC ≈ 112B on the wire (hdr+meta+canary).
// Disabled previously (max_inline_data=0); mlx5 comfortably supports ≥256.
constexpr uint32_t kMaxInlineData         = 256;
constexpr uint32_t kMaxClients            = 64;   // single-machine fan-in sim
constexpr uint32_t kSizeHistBins          = 32;
constexpr uint32_t kMaxOutstanding        = 16;   // paper uses up to 8
constexpr std::size_t kCacheLine          = 64;

// wr_id namespaces — separate RPC vs memory completions (§6)
constexpr uint64_t kWrIdRpcMask  = 0x100000000ULL;
constexpr uint64_t kWrIdMemMask  = 0x200000000ULL;
constexpr uint64_t kWrIdCredMask = 0x300000000ULL;
constexpr uint64_t kWrIdHeadMask = 0x400000000ULL; // RDMA read of remote Head

#define FLOCK_CHECK(cond, fmt, ...)                                            \
  do {                                                                         \
    if (!(cond)) {                                                             \
      std::fprintf(stderr, "[Flock] %s:%d: " fmt "\n", __FILE__, __LINE__,    \
                   ##__VA_ARGS__);                                             \
      std::fflush(stderr);                                                     \
      std::abort();                                                            \
    }                                                                          \
  } while (0)

#define FLOCK_LOG(fmt, ...)                                                    \
  do {                                                                         \
    std::fprintf(stderr, "[Flock] " fmt "\n", ##__VA_ARGS__);                  \
    std::fflush(stderr);                                                       \
  } while (0)

inline uint64_t rdtsc() {
  unsigned hi, lo;
  __asm__ __volatile__("rdtsc" : "=a"(lo), "=d"(hi));
  return (static_cast<uint64_t>(hi) << 32) | lo;
}

inline uint64_t make_canary() {
  uint64_t c = rdtsc() ^ (rdtsc() << 17) ^ 0x9e3779b97f4a7c15ULL;
  return c == 0 ? 0xdeadbeefcafebabeULL : c;
}

inline void cpu_relax() {
#if defined(__x86_64__)
  __asm__ __volatile__("pause");
#else
  __asm__ __volatile__("" ::: "memory");
#endif
}

struct Config {
  const char*  dev_name       = nullptr;
  int          ib_port        = 1;
  int          gid_index      = -1;
  uint16_t     tcp_port       = 23333;
  uint32_t     num_qps        = 16;
  uint32_t     max_active_qps = kMaxActiveQPs;
  uint32_t     init_credits   = kDefaultCredits;
  uint32_t     ring_bytes     = kRingBufSize;
  uint32_t     max_coalesce   = kMaxCoalesce;
  bool         enable_sched   = true;
  // §4.3: >0 enables application worker pool for RPC handlers
  uint32_t     num_rpc_workers = 0;
  // Multi-client accept count (server); 1 = single client
  uint32_t     expect_clients  = 1;
  // Fig.9 FaRM-like baseline: share QP with a spinlock instead of TCQ (§8.3.1)
  bool         use_spinlock    = false;
};

} // namespace flock
