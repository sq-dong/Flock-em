// Connection handle: multiplexes threads onto RC QPs (§3–§7)
#pragma once

#include "common.hpp"
#include "msg.hpp"
#include "rdma.hpp"
#include "ring.hpp"
#include "sched.hpp"
#include "tcq.hpp"

#include <array>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <thread>
#include <unordered_map>
#include <vector>

namespace flock {

struct RpcRequest {
  uint16_t    thread_id = 0;
  uint16_t    rpc_id    = 0;
  uint32_t    seq_id    = 0;
  const void* data      = nullptr; // points into request ring (zero-copy §4)
  uint32_t    len       = 0;
};

struct RpcResponse {
  void*    data = nullptr; // points into response staging (zero-copy)
  uint32_t len  = 0;
  uint32_t cap  = 0;
};

using RpcHandler = std::function<void(const RpcRequest& req, RpcResponse& resp)>;

struct QpEndpoint {
  uint32_t id = 0;
  ibv_qp*  qp = nullptr;
  ibv_cq*  send_cq = nullptr;
  ibv_cq*  recv_cq = nullptr;

  RingBuffer local_req;
  RingBuffer local_resp;
  char*      credit_scratch = nullptr;
  ibv_mr*    credit_mr = nullptr;

  MrInfo   remote_req{};
  MrInfo   remote_resp{};
  MrInfo   remote_credit{};
  MrInfo   remote_req_head{};  // for RDMA Read of peer Head (§4.1)
  MrInfo   remote_resp_head{};
  uint32_t remote_head = 0;
  uint32_t remote_tail = 0;

  // Local scratch for RDMA-read Head result
  alignas(kCacheLine) uint32_t head_scratch = 0;
  ibv_mr* head_scratch_mr = nullptr;

  // Each of these used to share cache lines with neighbors (tcq.tail_ ↔
  // credit.credits was the worst multi-thread FS hotspot).
  alignas(kCacheLine) ThreadCombiningQueue tcq;
  alignas(kCacheLine) QpCreditState        credit;

  // Fig.9 FaRM-like: threads share this QP via spinlock (not TCQ).
  alignas(kCacheLine) std::mutex            farm_mu;
  // Only one thread may post+wait on send_cq / touch remote_* ring cursors.
  alignas(kCacheLine) std::mutex            send_mu;
  // Serialize try_poll/consume on this QP's local_resp ring (§4.3 dispatcher).
  // Per-QP (not connection-wide): o=1 waiters must not serialize all QPs.
  alignas(kCacheLine) std::mutex            resp_mu;
  // At most one outstanding write-with-imm credit renew per QP.
  alignas(kCacheLine) std::atomic<bool>     credit_renew_inflight{false};

  alignas(kCacheLine) std::atomic<uint32_t> signal_counter{0};
  alignas(kCacheLine) std::atomic<uint32_t> unsignaled{0}; // outstanding unsignaled WRs

  std::vector<char> recv_bufs;
  ibv_mr*           recv_mr = nullptr;

  // §6: separate completion tracking
  alignas(kCacheLine) std::mutex                        mem_cv_mu;
  std::unordered_map<uint64_t, std::atomic<bool>*> mem_waiters;

  bool should_signal() {
    uint32_t c = signal_counter.fetch_add(1, std::memory_order_relaxed);
    bool sig = (c % kSelectiveSignalPeriod) == 0;
    // Force signal if too many unsignaled (CQ/SQ safety)
    if (unsignaled.load(std::memory_order_relaxed) >= kSelectiveSignalPeriod - 1)
      sig = true;
    return sig;
  }
};

struct ThreadLocalCtx {
  uint16_t tid = 0;
  uint32_t seq = 0;
  uint32_t assigned_qp = 0;
  uint32_t target_qp = 0; // scheduler's next assignment

  // Outstanding RPCs (any QP); §5.2 live migrate applies to new posts only
  // (responses match by seq across QPs).
  std::atomic<uint32_t> outstanding{0};
  std::atomic<bool>     migrate_pending{false};

  // Size histogram for true median (§5.2 Algorithm 1)
  uint64_t size_hist[kSizeHistBins]{};
  uint64_t n_reqs = 0;
  uint64_t total_bytes = 0;

  // One TCQ node + buffers per outstanding slot (paper outstanding ≤ 8).
  // alignas so adjacent slots do not share a line at the boundary (was %64=32).
  struct alignas(kCacheLine) Slot {
    TcqNode           node{};
    char              req_buf[kMaxPayload]{};
    char              resp_buf[kMaxPayload]{};
    uint32_t          seq = 0;
    uint32_t          resp_len = 0;
    std::atomic<bool> in_use{false};
    std::atomic<bool> submitted{false};
    std::atomic<bool> resp_ready{false};
  };
  static_assert(sizeof(Slot) % kCacheLine == 0,
                "Slot array stride must be cache-line aligned");
  Slot slots[kMaxOutstanding]{};
  TcqNode mem_node{}; // separate node for one-sided ops

  // §4.3: response dispatcher notifies the waiting app thread (no busy-spin).
  // Busy-wait at high fan-in × o=1 starves resp_disp and wedges the run.
  struct Pending {
    void*                    buf = nullptr;
    uint32_t                 cap = 0;
    uint32_t                 len = 0;
    // Atomic so waiters can observe delivery without holding mu (o=1
    // busy-drain path). Still set under mu when used with the CV path.
    std::atomic<bool>        ready{false};
    Slot*                    slot = nullptr;
    std::mutex               mu;
    std::condition_variable  cv;
  };
  std::mutex pending_mu;
  std::unordered_map<uint32_t, std::unique_ptr<Pending>> pending;

  uint64_t compute_median() const {
    uint64_t total = 0;
    for (auto c : size_hist) total += c;
    if (total == 0) return 64;
    uint64_t mid = total / 2, acc = 0;
    for (uint32_t b = 0; b < kSizeHistBins; ++b) {
      acc += size_hist[b];
      if (acc > mid) {
        // bin b ≈ [b*128, (b+1)*128)
        return b * 128ull + 64;
      }
    }
    return (kSizeHistBins - 1) * 128ull;
  }

  void record_size(uint32_t len) {
    uint32_t bin = len / 128;
    if (bin >= kSizeHistBins) bin = kSizeHistBins - 1;
    size_hist[bin]++;
    n_reqs++;
    total_bytes += len;
  }
};

// Optional RPC worker pool (§4.3)
struct WorkerJob {
  RpcRequest  req;
  RpcResponse resp;
  char        storage[kMaxPayload];
  RpcHandler* handler = nullptr;
  std::atomic<bool> done{false};
};

class ConnHandle {
public:
  Config     cfg;
  RdmaDevice dev;
  bool       owns_device = true; // false if device shared by FlockServer
  bool       is_server = false;
  uint32_t   node_id = 0;
  uint32_t   peer_id = 0;
  uint32_t   sender_id = 0; // index in shared QP scheduler

  std::vector<std::unique_ptr<QpEndpoint>> qps;
  std::array<RpcHandler, kMaxHandlers> handlers{};

  std::mutex thr_mu; // publish/iterate; hot drain uses atomic load
  std::array<std::atomic<ThreadLocalCtx*>, kMaxThreads> threads{};
  std::atomic<uint16_t> next_tid{0};
  std::vector<uint32_t> tid_to_qp;

  // Shared or private scheduler (server multi-client shares one)
  QpScheduler* qp_sched = nullptr;
  std::unique_ptr<QpScheduler> owned_sched;

  std::atomic<bool> run_bg{false};
  // Server: last time poll_requests_one handled a real RPC (ns, steady).
  // Peer-close must not stop workers while the client is still active —
  // false/early FIN peeks under fig11 L1024 tore down live senders (21/23).
  std::atomic<uint64_t> last_req_ns{0};
  std::atomic<uint32_t> fin_hints{0};
  std::thread bg_thread;
  std::thread resp_disp;
  std::thread req_disp; // legacy single dispatcher (unused when per-qp)
  std::vector<std::thread> req_disp_qps; // §4.3 one dispatcher per QP
  std::vector<std::thread> rpc_workers;

  // Server: credit ACKs deferred when resp ring was full (retry in poll_credits).
  struct DeferredAck {
    QpEndpoint* ep = nullptr;
    uint32_t    grant = 0;
  };
  std::vector<DeferredAck> deferred_acks_;

  // Worker pool queue
  std::mutex              job_mu;
  std::condition_variable job_cv;
  std::queue<WorkerJob*>  job_q;

  ibv_mr* app_mr = nullptr;
  MrInfo  remote_app_mr{};

  int listen_fd = -1;
  int conn_fd   = -1;

  ConnHandle();
  ~ConnHandle();

  bool init_device();
  bool create_qps(uint32_t n);
  bool exchange_bootstrap(bool as_server);
  void start_workers();
  void stop_workers();

  ThreadLocalCtx* register_thread();
  QpEndpoint* pick_qp(ThreadLocalCtx* tls); // §5.2 live migrate for new posts

  int send_rpc(uint16_t rpc_id, const void* data, uint32_t len,
               void* resp_buf, uint32_t resp_cap, uint32_t* resp_len);
  int send_rpc_async(uint16_t rpc_id, const void* data, uint32_t len,
                     uint32_t* out_seq);
  int wait_rpc(uint32_t seq, void* resp_buf, uint32_t resp_cap,
               uint32_t* resp_len);
  int poll_responses();
  // Non-blocking: try each QP's resp_mu (TCQ followers / wait helpers).
  int poll_responses_try();
  int poll_requests();
  int poll_requests_one(QpEndpoint* ep);
  int poll_credits();
  int poll_send_cq(QpEndpoint* ep); // selective-signal reclaim + mem completions

  int mem_op(ibv_send_wr* wr, uint64_t wr_id_tag);

  void request_credits(QpEndpoint* ep);
  void maybe_renew_credits(QpEndpoint* ep);
  bool refresh_remote_head(QpEndpoint* ep); // RDMA Read Head (§4.1)
  // Client: drain resp rings + renew credits (unstick livelocks when bg starved).
  void client_make_progress();
  bool post_credit_ack(QpEndpoint* ep, uint32_t grant);

  bool send_coalesced_resp(QpEndpoint* ep, const std::vector<RpcRequest>& reqs,
                           const std::vector<RpcResponse>& resps,
                           uint32_t credits_grant);

  // True leader work (called by leader thread only; handoff wakes next)
  void run_as_leader(QpEndpoint* ep, TcqNode* head);
  // Used by TCQ leader and FaRM spinlock path (§8.3.1).
  bool send_coalesced_rpc(QpEndpoint* ep, TcqNode** nodes, uint16_t n);

private:
  void leader_rpc_batch(QpEndpoint* ep, TcqNode* leader);
  void leader_mem_batch(QpEndpoint* ep, TcqNode* leader);
  void client_bg_loop();
  void server_bg_loop();
  void worker_loop();
  // Caller holds send_lk. Unlocks briefly while spinning for ring space.
  // max_spins==0 ⇒ wait forever; otherwise return UINT32_MAX on timeout.
  uint32_t remote_alloc(QpEndpoint* ep, uint32_t need, bool for_req,
                        std::unique_lock<std::mutex>& send_lk,
                        uint64_t max_spins = 0);
  // §7 selective signaling: post Write; wait CQ only when signaled.
  void post_selective_write(QpEndpoint* ep, uint64_t laddr, uint32_t lkey,
                            uint64_t raddr, uint32_t rkey, uint32_t len,
                            uint64_t wr_id);
  // Same as post_selective_write but returns false on post/CQ failure
  // instead of aborting (server resp / credit-ACK path).
  bool post_selective_write_ex(QpEndpoint* ep, uint64_t laddr, uint32_t lkey,
                               uint64_t raddr, uint32_t rkey, uint32_t len,
                               uint64_t wr_id, bool wait_ok_soft);
  void force_signal_flush(QpEndpoint* ep);
};

} // namespace flock
