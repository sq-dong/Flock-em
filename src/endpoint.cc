#include "flock/endpoint.hpp"
#include "flock/flock.h"
#include "flock/server.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <thread>

namespace flock {

static thread_local ThreadLocalCtx* tls_ctx = nullptr;

static void submit_rpc_node(ConnHandle* self, QpEndpoint* ep, TcqNode& node);
static void follower_park(uint64_t spins);

// Free bytes in a remote ring given peer Head and our Tail (§4.1).
static uint32_t ring_free_bytes(uint32_t head, uint32_t tail, uint32_t sz) {
  if (head == tail) return sz - 1;
  if (head > tail) return head - tail - 1;
  return sz - tail + head - 1;
}

// Adopt piggybacked Head only for a forward step within the occupied region
// [cur → tail). Free-space comparison is wrong after wrap (stale piggy=0
// looks "emptiest"). Unconditional assign is also wrong under o=1
// send-before-consume retries (stale piggy regresses Head → false full).
static void adopt_remote_head(QpEndpoint* ep, uint32_t piggy, uint32_t sz) {
  const uint32_t cur = ep->remote_head;
  const uint32_t tail = ep->remote_tail;
  if (piggy == cur || sz == 0) return;
  const uint32_t occupied =
      (tail >= cur) ? (tail - cur) : (sz - cur + tail);
  if (occupied == 0) return; // empty: peer Head should already equal Tail
  const uint32_t advance =
      (piggy >= cur) ? (piggy - cur) : (sz - cur + piggy);
  // Must not jump past Tail into unwritten space (rejects stale 0 after wrap).
  if (advance > 0 && advance <= occupied)
    ep->remote_head = piggy;
}

// Drain one QP's local_resp ring. Caller must hold ep->resp_mu.
static int drain_resp_ring(ConnHandle* self, QpEndpoint* ep) {
  int delivered = 0;
  const uint32_t max_coal = self->cfg.max_coalesce;
  const int32_t cap = static_cast<int32_t>(self->cfg.init_credits);
  const uint32_t sz = self->cfg.ring_bytes;
  while (true) {
    MsgHeader* hdr = ep->local_resp.try_poll();
    if (!hdr) break;
    if (hdr->total_len < sizeof(MsgHeader) + sizeof(uint64_t) ||
        hdr->total_len > ep->local_resp.size() || hdr->num_msgs > max_coal) {
      ep->local_resp.consume(hdr);
      continue;
    }
    if (hdr->flags & kFlagCreditAck) {
      if (hdr->num_msgs == 0) {
        // Pure credit renew ACK (§5.1): grant is absolute refill of C.
        if (hdr->credits) {
          int32_t g = std::min(static_cast<int32_t>(hdr->credits), cap);
          int32_t cur = ep->credit.credits.load(std::memory_order_relaxed);
          // Paper: "C more credits" — additive, capped at C.
          int32_t sum = cur + g;
          ep->credit.credits.store(sum > cap ? cap : sum,
                                   std::memory_order_release);
        }
        ep->credit_renew_inflight.store(false, std::memory_order_release);
      } else if (hdr->credits) {
        int32_t cur =
            ep->credit.credits.fetch_add(static_cast<int32_t>(hdr->credits),
                                         std::memory_order_acq_rel) +
            static_cast<int32_t>(hdr->credits);
        if (cur > cap)
          ep->credit.credits.store(cap, std::memory_order_release);
        if (ep->credit.credits.load(std::memory_order_acquire) > cap / 2)
          ep->credit_renew_inflight.store(false, std::memory_order_release);
      }
    }
    ep->credit.active.store(!(hdr->flags & kFlagInactiveQP),
                            std::memory_order_release);
    adopt_remote_head(ep, hdr->head_piggy, sz);
    if (hdr->num_msgs == 0) {
      ep->local_resp.consume(hdr);
      continue;
    }
    const char* msg_end =
        reinterpret_cast<char*>(hdr) + hdr->total_len - sizeof(uint64_t);
    char* cursor = reinterpret_cast<char*>(hdr) + sizeof(MsgHeader);
    for (uint16_t i = 0; i < hdr->num_msgs; ++i) {
      if (cursor + sizeof(MsgMeta) > msg_end) break;
      auto* meta = reinterpret_cast<MsgMeta*>(cursor);
      cursor += sizeof(MsgMeta);
      if (meta->data_len > kMaxPayload || cursor + meta->data_len > msg_end)
        break;
      const char* payload = cursor;
      cursor += meta->data_len;
      ThreadLocalCtx* t = nullptr;
      if (meta->thread_id < kMaxThreads)
        t = self->threads[meta->thread_id].load(std::memory_order_acquire);
      if (t) {
        ThreadLocalCtx::Pending* p = nullptr;
        {
          std::lock_guard<std::mutex> g(t->pending_mu);
          auto it = t->pending.find(meta->seq_id);
          if (it != t->pending.end()) p = it->second.get();
        }
        if (p) {
          {
            std::lock_guard<std::mutex> plk(p->mu);
            uint32_t n = std::min(meta->data_len, p->cap);
            if (p->buf && n) std::memcpy(p->buf, payload, n);
            p->len = n;
            if (p->slot) {
              p->slot->resp_len = n;
              p->slot->resp_ready.store(true, std::memory_order_release);
            }
            p->ready.store(true, std::memory_order_release);
          }
          p->cv.notify_one();
          ++delivered;
        } else {
          static std::atomic<uint64_t> drops{0};
          uint64_t d = drops.fetch_add(1, std::memory_order_relaxed) + 1;
          if ((d & 0xff) == 1)
            FLOCK_LOG("drop resp tid=%u seq=%u (pending miss) n=%llu",
                      meta->thread_id, meta->seq_id, (unsigned long long)d);
        }
      } else {
        static std::atomic<uint64_t> no_tls{0};
        uint64_t d = no_tls.fetch_add(1, std::memory_order_relaxed) + 1;
        if ((d & 0xff) == 1)
          FLOCK_LOG("drop resp tid=%u seq=%u (no tls) n=%llu",
                    meta->thread_id, meta->seq_id, (unsigned long long)d);
      }
    }
    ep->local_resp.consume(hdr);
  }
  return delivered;
}

// ---------------- TCP helpers ----------------

static int tcp_listen(uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  FLOCK_CHECK(fd >= 0, "socket");
  int yes = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(port);
  FLOCK_CHECK(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0,
              "bind %u", port);
  FLOCK_CHECK(::listen(fd, 128) == 0, "listen");
  return fd;
}

static int tcp_accept(int lfd) {
  int fd = ::accept(lfd, nullptr, nullptr);
  FLOCK_CHECK(fd >= 0, "accept");
  int yes = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
  return fd;
}

static int tcp_connect(const char* host, uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  FLOCK_CHECK(fd >= 0, "socket");
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  FLOCK_CHECK(inet_pton(AF_INET, host, &addr.sin_addr) == 1, "bad host %s", host);
  for (int i = 0; i < 200; ++i) {
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) {
      int yes = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
      return fd;
    }
    usleep(50000);
  }
  FLOCK_CHECK(false, "connect %s:%u failed", host, port);
  return -1;
}

static bool io_all(int fd, void* buf, size_t n, bool do_send) {
  char* p = static_cast<char*>(buf);
  while (n) {
    ssize_t r = do_send ? ::send(fd, p, n, 0) : ::recv(fd, p, n, 0);
    if (r <= 0) return false;
    p += r;
    n -= static_cast<size_t>(r);
  }
  return true;
}

// ---------------- ConnHandle lifecycle ----------------

ConnHandle::ConnHandle() { tid_to_qp.assign(kMaxThreads, 0); }

ConnHandle::~ConnHandle() {
  stop_workers();
  if (is_server && qp_sched) qp_sched->unregister_sender(sender_id);
  if (conn_fd >= 0) ::close(conn_fd);
  if (listen_fd >= 0) ::close(listen_fd);
  if (app_mr) ibv_dereg_mr(app_mr);
  for (auto& ep : qps) {
    if (!ep) continue;
    if (ep->qp) ibv_destroy_qp(ep->qp);
    if (ep->send_cq) ibv_destroy_cq(ep->send_cq);
    if (ep->recv_cq) ibv_destroy_cq(ep->recv_cq);
    ep->local_req.destroy();
    ep->local_resp.destroy();
    if (ep->credit_mr) ibv_dereg_mr(ep->credit_mr);
    std::free(ep->credit_scratch);
    if (ep->recv_mr) ibv_dereg_mr(ep->recv_mr);
    if (ep->head_scratch_mr) ibv_dereg_mr(ep->head_scratch_mr);
  }
  qps.clear();
  for (auto& slot : threads)
    delete slot.exchange(nullptr, std::memory_order_relaxed);
  if (owns_device) dev.close();
}

bool ConnHandle::init_device() {
  if (!owned_sched)
    owned_sched = std::make_unique<QpScheduler>(cfg.max_active_qps);
  if (!qp_sched) qp_sched = owned_sched.get();
  return owns_device ? dev.open(cfg.dev_name, cfg.ib_port, cfg.gid_index) : true;
}

bool ConnHandle::create_qps(uint32_t n) {
  qps.reserve(n);
  for (uint32_t i = 0; i < n; ++i) {
    auto ep = std::make_unique<QpEndpoint>();
    ep->id = i;
    ep->send_cq = dev.create_cq(static_cast<int>(kQPDepth));
    ep->recv_cq = dev.create_cq(static_cast<int>(kQPDepth));
    ep->qp = create_rc_qp(dev.pd, ep->send_cq, ep->recv_cq, kQPDepth);
    qp_to_init(ep->qp, dev);
    FLOCK_CHECK(ep->local_req.init(dev, cfg.ring_bytes), "req ring");
    FLOCK_CHECK(ep->local_resp.init(dev, cfg.ring_bytes), "resp ring");

    ep->credit_scratch =
        static_cast<char*>(std::aligned_alloc(64, sizeof(CreditRequest)));
    std::memset(ep->credit_scratch, 0, sizeof(CreditRequest));
    ep->credit_mr = dev.reg_mr(
        ep->credit_scratch, sizeof(CreditRequest),
        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE |
            IBV_ACCESS_REMOTE_READ);
    ep->credit.credits.store(static_cast<int32_t>(cfg.init_credits));
    ep->credit.active.store(true);

    ep->head_scratch_mr = dev.reg_mr(
        &ep->head_scratch, sizeof(ep->head_scratch),
        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ);

    ep->recv_bufs.resize(kQPDepth * 64);
    ep->recv_mr = dev.reg_mr(ep->recv_bufs.data(), ep->recv_bufs.size(),
                             IBV_ACCESS_LOCAL_WRITE);
    for (uint32_t r = 0; r < kQPDepth; ++r) {
      post_recv(ep->qp,
                reinterpret_cast<uint64_t>(ep->recv_bufs.data() + r * 64),
                ep->recv_mr->lkey, 64, r);
    }
    qps.push_back(std::move(ep));
  }
  return true;
}

bool ConnHandle::exchange_bootstrap(bool as_server) {
  BootstrapHdr hdr{};
  hdr.magic = kBootstrapMagic;
  hdr.num_qps = static_cast<uint32_t>(qps.size());
  hdr.ring_bytes = cfg.ring_bytes;
  hdr.init_credits = cfg.init_credits;
  hdr.node_id = node_id;

  std::vector<BootstrapQp> local(qps.size());
  for (size_t i = 0; i < qps.size(); ++i) {
    auto& ep = *qps[i];
    local[i].qp.qpn = ep.qp->qp_num;
    local[i].qp.lid = dev.lid;
    local[i].qp.psn = kRcPsn; // fixed PSN (SepHash / SMART style)
    if (dev.gid_index >= 0)
      std::memcpy(local[i].qp.gid, &dev.gid, 16);
    else
      std::memset(local[i].qp.gid, 0, 16);
    local[i].req_ring = ep.local_req.info();
    local[i].resp_ring = ep.local_resp.info();
    local[i].credit_buf = {reinterpret_cast<uint64_t>(ep.credit_scratch),
                            ep.credit_mr->rkey,
                            static_cast<uint32_t>(sizeof(CreditRequest))};
    local[i].req_head = ep.local_req.head_info();
    local[i].resp_head = ep.local_resp.head_info();
  }

  BootstrapHdr rh{};
  std::vector<BootstrapQp> remote(qps.size());

  auto send_side = [&] {
    FLOCK_CHECK(io_all(conn_fd, &hdr, sizeof(hdr), true), "send hdr");
    FLOCK_CHECK(io_all(conn_fd, local.data(),
                       local.size() * sizeof(BootstrapQp), true),
                "send qps");
  };
  auto recv_side = [&] {
    FLOCK_CHECK(io_all(conn_fd, &rh, sizeof(rh), false), "recv hdr");
    FLOCK_CHECK(rh.magic == kBootstrapMagic && rh.num_qps == hdr.num_qps,
                "bootstrap mismatch");
    remote.resize(rh.num_qps);
    FLOCK_CHECK(io_all(conn_fd, remote.data(),
                       remote.size() * sizeof(BootstrapQp), false),
                "recv qps");
  };

  if (as_server) {
    recv_side();
    send_side();
  } else {
    send_side();
    recv_side();
  }
  peer_id = rh.node_id;

  for (size_t i = 0; i < qps.size(); ++i) {
    auto& ep = *qps[i];
    FLOCK_LOG("%s qp%zu local_qpn=%u peer_qpn=%u peer_lid=%u psn=%u",
              is_server ? "srv" : "cli", i, ep.qp->qp_num, remote[i].qp.qpn,
              remote[i].qp.lid, remote[i].qp.psn);
    qp_to_rtr(ep.qp, dev, remote[i].qp);
    qp_to_rts(ep.qp, local[i].qp.psn);
    if (is_server) {
      ep.remote_resp = remote[i].resp_ring;
      ep.remote_credit = remote[i].credit_buf;
      ep.remote_resp_head = remote[i].resp_head;
      ep.remote_req_head = remote[i].req_head;
    } else {
      ep.remote_req = remote[i].req_ring;
      ep.remote_credit = remote[i].credit_buf;
      ep.remote_req_head = remote[i].req_head;
      ep.remote_resp_head = remote[i].resp_head;
    }
  }

  // TCP barrier: both peers reach RTS before any RDMA traffic.
  uint32_t go = 1, peer_go = 0;
  if (as_server) {
    FLOCK_CHECK(io_all(conn_fd, &peer_go, sizeof(peer_go), false), "barrier");
    FLOCK_CHECK(io_all(conn_fd, &go, sizeof(go), true), "barrier");
  } else {
    FLOCK_CHECK(io_all(conn_fd, &go, sizeof(go), true), "barrier");
    FLOCK_CHECK(io_all(conn_fd, &peer_go, sizeof(peer_go), false), "barrier");
  }
  FLOCK_CHECK(peer_go == 1, "barrier value");
  return true;
}

void ConnHandle::start_workers() {
  run_bg.store(true);
  if (is_server) {
    if (qp_sched)
      qp_sched->register_sender(sender_id, static_cast<uint32_t>(qps.size()));
    bg_thread = std::thread([this] { server_bg_loop(); });
    // Four dispatcher shards (not 1:1 with QPs): 23×11 busy-spin threads
    // tanked fig6 thrpt ~4×. Sharding still limits one stalled QP group.
    const size_t nqp = qps.size();
    constexpr size_t kShards = 4;
    const size_t shard = std::max<size_t>(1, (nqp + kShards - 1) / kShards);
    for (size_t s = 0; s < kShards && s * shard < nqp; ++s) {
      const size_t lo = s * shard;
      const size_t hi = std::min(nqp, lo + shard);
      auto loop = [this, lo, hi] {
        uint32_t idle = 0;
        while (run_bg.load(std::memory_order_acquire)) {
          int n = 0;
          for (size_t i = lo; i < hi; ++i)
            n += poll_requests_one(qps[i].get());
          if (n == 0) {
            // 23×4 busy-spin shards starve credit bg / peer progress on
            // overloaded single-host fan-in; yield periodically when idle.
            if ((++idle & 1023) == 0) std::this_thread::yield();
            else cpu_relax();
          } else {
            idle = 0;
          }
        }
      };
      if (s == 0) req_disp = std::thread(loop);
      else req_disp_qps.emplace_back(loop);
    }
    for (uint32_t i = 0; i < cfg.num_rpc_workers; ++i)
      rpc_workers.emplace_back([this] { worker_loop(); });
  } else {
    bg_thread = std::thread([this] { client_bg_loop(); });
    // Do NOT poll send_cq here — the posting thread waits on signaled WCs.
    // Stealing CQEs caused rpc-write CQ timeouts under concurrency.
    // Dedicated response thread: busy-poll when hot so o=1 waiters (pure CV
    // sleep) get prompt notify; yield only after sustained idle.
    resp_disp = std::thread([this] {
      uint32_t idle = 0;
      while (run_bg.load(std::memory_order_acquire)) {
        if (poll_responses() == 0) {
          // Yield less eagerly — t48@11 o=1 coalesce needs the dedicated
          // drain thread to stay hot or wait_rpc stalls with full credits.
          if ((++idle & 65535) == 0) std::this_thread::yield();
          else cpu_relax();
        } else {
          idle = 0;
        }
      }
    });
  }
}

void ConnHandle::stop_workers() {
  run_bg.store(false);
  job_cv.notify_all();
  if (bg_thread.joinable()) bg_thread.join();
  if (resp_disp.joinable()) resp_disp.join();
  if (req_disp.joinable()) req_disp.join();
  for (auto& t : req_disp_qps)
    if (t.joinable()) t.join();
  req_disp_qps.clear();
  for (auto& t : rpc_workers)
    if (t.joinable()) t.join();
  rpc_workers.clear();
}

void ConnHandle::worker_loop() {
  while (run_bg.load(std::memory_order_acquire)) {
    WorkerJob* job = nullptr;
    {
      std::unique_lock<std::mutex> lk(job_mu);
      job_cv.wait_for(lk, std::chrono::milliseconds(1), [&] {
        return !job_q.empty() || !run_bg.load();
      });
      if (!job_q.empty()) {
        job = job_q.front();
        job_q.pop();
      }
    }
    if (!job) continue;
    if (job->handler && *job->handler)
      (*job->handler)(job->req, job->resp);
    job->done.store(true, std::memory_order_release);
  }
}

ThreadLocalCtx* ConnHandle::register_thread() {
  if (tls_ctx) return tls_ctx;
  auto* ctx = new ThreadLocalCtx();
  ctx->tid = next_tid.fetch_add(1, std::memory_order_relaxed);
  FLOCK_CHECK(ctx->tid < kMaxThreads, "too many threads");
  {
    std::lock_guard<std::mutex> g(thr_mu);
    threads[ctx->tid].store(ctx, std::memory_order_release);
    ctx->assigned_qp = ctx->tid % static_cast<uint16_t>(qps.size());
    ctx->target_qp = ctx->assigned_qp;
    tid_to_qp[ctx->tid] = ctx->assigned_qp;
  }
  tls_ctx = ctx;
  return ctx;
}

// §5.2: new posts follow target_qp; responses match by seq across QPs.
QpEndpoint* ConnHandle::pick_qp(ThreadLocalCtx* tls) {
  auto is_active = [&](uint32_t qi) -> bool {
    return qi < qps.size() &&
           qps[qi]->credit.active.load(std::memory_order_acquire);
  };
  auto has_credit = [&](uint32_t qi) -> bool {
    return qps[qi]->credit.credits.load(std::memory_order_acquire) > 0;
  };
  auto qp_rank = [&](uint32_t qi) -> int {
    if (!is_active(qi)) return 0;
    return has_credit(qi) ? 2 : 1;
  };
  auto best_active = [&]() -> uint32_t {
    uint32_t best = 0;
    int best_r = -1;
    for (size_t i = 0; i < qps.size(); ++i) {
      int r = qp_rank(static_cast<uint32_t>(i));
      if (r > best_r) {
        best_r = r;
        best = static_cast<uint32_t>(i);
      }
    }
    return best;
  };

  // Live migrate for new posts. If current QP is still healthy, defer
  // size-based remaps until drained to cut long-run thrash livelocks; always
  // migrate immediately off an inactive QP.
  if (tls->migrate_pending.load(std::memory_order_acquire) ||
      tls->target_qp != tls->assigned_qp) {
    const bool force = !is_active(tls->assigned_qp);
    const bool drained =
        tls->outstanding.load(std::memory_order_acquire) == 0;
    if (force || drained) {
      uint32_t tgt = tls->target_qp;
      if (!is_active(tgt)) tgt = best_active();
      if (is_active(tgt)) {
        tls->assigned_qp = tgt;
        tls->target_qp = tgt;
        tid_to_qp[tls->tid] = tgt;
        tls->migrate_pending.store(false, std::memory_order_release);
      }
    }
  }

  uint32_t id = tls->assigned_qp;
  if (id >= qps.size()) id = 0;
  if (!is_active(id)) {
    uint32_t best = best_active();
    if (qp_rank(best) > 0) {
      id = best;
      tls->assigned_qp = id;
      tls->target_qp = id;
      tls->migrate_pending.store(false, std::memory_order_release);
      tid_to_qp[tls->tid] = id;
    }
  }
  return qps[id].get();
}

int ConnHandle::poll_send_cq(QpEndpoint* ep) {
  ibv_wc wcs[32];
  int n = poll_cq(ep->send_cq, 32, wcs);
  for (int i = 0; i < n; ++i) {
    if (wcs[i].status != IBV_WC_SUCCESS) {
      FLOCK_LOG("send wc status %d wr_id=%lx", wcs[i].status,
                (unsigned long)wcs[i].wr_id);
      continue;
    }
    uint64_t id = wcs[i].wr_id;
    if ((id & 0xF00000000ULL) == kWrIdMemMask) {
      std::lock_guard<std::mutex> g(ep->mem_cv_mu);
      auto it = ep->mem_waiters.find(id);
      if (it != ep->mem_waiters.end()) {
        it->second->store(true, std::memory_order_release);
        ep->mem_waiters.erase(it);
      }
    }
    // RPC/credit signaled WRs just reclaim unsignaled budget
    ep->unsignaled.store(0, std::memory_order_relaxed);
  }
  return n;
}

void ConnHandle::force_signal_flush(QpEndpoint* ep) {
  // Drain CQ until unsignaled budget is cleared by a prior signaled WR.
  while (ep->unsignaled.load(std::memory_order_relaxed) > 0) {
    if (poll_send_cq(ep) == 0) cpu_relax();
  }
}

// §7 selective signaling: post Write; wait CQ only when signaled.
// Returns false only if ibv_post_send fails. Soft-logs WC errors when
// wait_ok_soft (server resp/credit path must not abort a live QP).
bool ConnHandle::post_selective_write_ex(QpEndpoint* ep, uint64_t laddr,
                                         uint32_t lkey, uint64_t raddr,
                                         uint32_t rkey, uint32_t len,
                                         uint64_t wr_id, bool wait_ok_soft) {
  const bool sig = ep->should_signal();
  if (!post_write(ep->qp, laddr, lkey, raddr, rkey, len, sig, wr_id))
    return false;
  if (sig) {
    ibv_wc wc{};
    int spins = 0;
    // Same SQ carries RPC / credit / head-read CQEs. Keep §7 selective
    // signal policy; only ignore foreign-namespace CQEs so a stale head-read
    // cannot retire this signaled Write early.
    const uint64_t want_ns = wr_id & 0xF00000000ULL;
    for (;;) {
      while (poll_cq(ep->send_cq, 1, &wc) == 0) {
        if (++spins == 20'000'000) {
          ibv_qp_attr qa{};
          ibv_qp_init_attr ia{};
          ibv_query_qp(ep->qp, &qa, IBV_QP_STATE, &ia);
          if (wait_ok_soft) {
            // WR already posted — caller must not resend; keep going.
            FLOCK_LOG("selective write CQ timeout qp%u state=%d (soft)", ep->id,
                      (int)qa.qp_state);
            ep->unsignaled.store(0, std::memory_order_relaxed);
            return true;
          }
          FLOCK_CHECK(false, "selective write CQ timeout qp_state=%d",
                      (int)qa.qp_state);
        }
        cpu_relax();
      }
      if ((wc.wr_id & 0xF00000000ULL) != want_ns) {
        ep->unsignaled.store(0, std::memory_order_relaxed);
        continue;
      }
      break;
    }
    // A signaled CQE reclaims prior unsignaled WRs on this SQ (RC ordering).
    poll_send_cq(ep);
    ep->unsignaled.store(0, std::memory_order_relaxed);
    if (wc.status != IBV_WC_SUCCESS) {
      if (wait_ok_soft) {
        FLOCK_LOG("selective write wc %d qp%u wr=%lx (soft)", wc.status,
                  ep->id, (unsigned long)wr_id);
        return true; // posted; caller must not resend the same seq
      }
      FLOCK_CHECK(false, "selective write wc %d", wc.status);
    }
  } else {
    ep->unsignaled.fetch_add(1, std::memory_order_relaxed);
  }
  return true;
}

// §7: selective signaling — only wait for CQ on signaled WRs.
void ConnHandle::post_selective_write(QpEndpoint* ep, uint64_t laddr,
                                      uint32_t lkey, uint64_t raddr,
                                      uint32_t rkey, uint32_t len,
                                      uint64_t wr_id) {
  FLOCK_CHECK(post_selective_write_ex(ep, laddr, lkey, raddr, rkey, len, wr_id,
                                      /*wait_ok_soft=*/false),
              "selective write");
}

// Caller must hold ep->send_mu.
bool ConnHandle::refresh_remote_head(QpEndpoint* ep) {
  // §4.1: RDMA Read peer's published Head when piggyback is stale.
  // Soft-fail on transient WC errors (RETRY_EXC=12 / RNR=13): aborting the
  // whole server on one congested QP killed fig11 mid-run. Retry a few times
  // — a single failed read under t48 fan-in left remote_head stale and the
  // resp ring looked permanently full (client peek=0, wait_rpc stuck).
  MrInfo& hi = is_server ? ep->remote_resp_head : ep->remote_req_head;
  if (hi.addr == 0) return false;
  for (int attempt = 0; attempt < 4; ++attempt) {
    if (!post_read(ep->qp, reinterpret_cast<uint64_t>(&ep->head_scratch),
                   ep->head_scratch_mr->lkey, hi.addr, hi.rkey, sizeof(uint32_t),
                   /*signal=*/true, kWrIdHeadMask | ep->id)) {
      for (int b = 0; b < 64 * (attempt + 1); ++b) cpu_relax();
      continue;
    }
    ibv_wc wc{};
    int spins = 0;
    bool got = false;
    for (;;) {
      while (poll_cq(ep->send_cq, 1, &wc) == 0) {
        if (++spins > 20'000'000) {
          FLOCK_LOG("head read CQ timeout qp%u", ep->id);
          got = false;
          break;
        }
        if ((spins & 1023) == 0) std::this_thread::yield();
        else cpu_relax();
      }
      if (spins > 20'000'000) break;
      // Drain any stale CQEs; only accept our head-read wr_id.
      if ((wc.wr_id & 0xF00000000ULL) != kWrIdHeadMask) {
        ep->unsignaled.store(0, std::memory_order_relaxed);
        continue;
      }
      got = true;
      break;
    }
    ep->unsignaled.store(0, std::memory_order_relaxed);
    if (!got) continue;
    if (wc.status != IBV_WC_SUCCESS) {
      FLOCK_LOG("head read wc %d qp%u (soft)", wc.status, ep->id);
      for (int b = 0; b < 64 * (attempt + 1); ++b) cpu_relax();
      continue;
    }
    // RDMA Read of published Head is authoritative (unlike piggybacks).
    ep->remote_head = ep->head_scratch;
    return true;
  }
  return false;
}

void ConnHandle::request_credits(QpEndpoint* ep) {
  auto* cr = reinterpret_cast<CreditRequest*>(ep->credit_scratch);
  cr->qp_local_id = ep->id;
  cr->coalescing_median = ep->credit.median_coalesce();
  cr->credits_wanted = cfg.init_credits;
  std::lock_guard<std::mutex> g(ep->send_mu);
  // A few attempts: peer RQ can briefly underrun under farm4 fan-in; RNR used
  // to FLOCK_CHECK-abort the whole bench. Retry then clear inflight so the
  // caller can renew again once the server catches up.
  constexpr int kMaxCreditAttempts = 8;
  for (int attempt = 0; attempt < kMaxCreditAttempts; ++attempt) {
    if (!post_write_imm(ep->qp, reinterpret_cast<uint64_t>(ep->credit_scratch),
                        ep->credit_mr->lkey, ep->remote_credit.addr,
                        ep->remote_credit.rkey, sizeof(CreditRequest), ep->id,
                        /*signal=*/true, kWrIdCredMask | ep->id)) {
      continue;
    }
    ibv_wc wc{};
    while (poll_cq(ep->send_cq, 1, &wc) == 0) cpu_relax();
    ep->unsignaled.store(0, std::memory_order_relaxed);
    if (wc.status == IBV_WC_SUCCESS) {
      ep->credit.clear_samples();
      return;
    }
    // IBV_WC_RNR_RETRY_EXC_ERR (13) / RETRY_EXC (12): back off briefly.
    for (int b = 0; b < 64 * (attempt + 1); ++b) cpu_relax();
  }
  ep->credit_renew_inflight.store(false, std::memory_order_release);
}

void ConnHandle::maybe_renew_credits(QpEndpoint* ep) {
  // Paper §5.1: after consuming half of C, request C more via Write-with-imm.
  // Piggybacked response credits are additional steady-state replenishment.
  // Skip renews on inactive QPs — grant will be 0 and RQ spam worsens livelock.
  if (!ep->credit.active.load(std::memory_order_acquire)) return;
  const int32_t cur = ep->credit.credits.load(std::memory_order_acquire);
  if (cur > static_cast<int32_t>(cfg.init_credits / 2))
    return;
  bool expected = false;
  if (!ep->credit_renew_inflight.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel)) {
    // Prior renew stuck (dropped ACK / inactive QP): allow retry when credits
    // are low (≤ C/4), not only when fully drained — otherwise a lost ACK
    // with cur∈(0, C/2] livelocks senders under large-msg fig11 load.
    if (cur > static_cast<int32_t>(cfg.init_credits / 4)) return;
    ep->credit_renew_inflight.store(false, std::memory_order_release);
    expected = false;
    if (!ep->credit_renew_inflight.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel))
      return;
  }
  request_credits(ep);
}

void ConnHandle::client_make_progress() {
  if (is_server) return;
  // try-lock only: blocking poll_responses from many wait_rpc threads
  // stampeded resp_mu and starved the dedicated resp_disp (23×32).
  // Do NOT poll_send_cq here — posting threads wait on signaled WCs;
  // stealing CQEs caused selective-write timeouts and multi-µs latency.
  poll_responses_try();
  for (auto& ep : qps)
    maybe_renew_credits(ep.get());
}

// Caller must hold send_lk (alloc + pad WRITE + Head READ share send CQ).
uint32_t ConnHandle::remote_alloc(QpEndpoint* ep, uint32_t need, bool for_req,
                                  std::unique_lock<std::mutex>& send_lk,
                                  uint64_t max_spins) {
  const uint32_t sz = cfg.ring_bytes;
  RingBuffer& local = for_req ? ep->local_req : ep->local_resp;
  MrInfo& remote = for_req ? ep->remote_req : ep->remote_resp;

  auto free_bytes = [&](uint32_t tail) -> uint32_t {
    return ring_free_bytes(ep->remote_head, tail, sz);
  };

  auto write_wrap_pad = [&](uint32_t t) {
    // Place an explicit wrap pad so the peer's try_poll jumps to 0 even when
    // the unused tail gap is larger than a header (§4.1).
    if (sz - t < sizeof(MsgHeader) || remote.addr == 0) {
      ep->remote_tail = 0;
      return;
    }
    auto* pad = reinterpret_cast<MsgHeader*>(local.data() + t);
    std::memset(pad, 0, sizeof(MsgHeader));
    pad->flags = kFlagWrapPad;
    pad->total_len = static_cast<uint32_t>(sizeof(MsgHeader));
    // Control-path pad stays signaled (ordering with subsequent payload).
    FLOCK_CHECK(post_write(ep->qp, reinterpret_cast<uint64_t>(pad),
                           local.lkey(), remote.addr + t, remote.rkey,
                           sizeof(MsgHeader), /*signal=*/true,
                           kWrIdRpcMask | 0xA00 | ep->id),
                "wrap pad");
    ibv_wc wc{};
    for (uint64_t pad_spins = 0; poll_cq(ep->send_cq, 1, &wc) == 0;
         ++pad_spins) {
      if ((pad_spins & 1023) == 0) std::this_thread::yield();
      else cpu_relax();
    }
    FLOCK_CHECK(wc.status == IBV_WC_SUCCESS, "wrap pad wc %d", wc.status);
    ep->unsignaled.store(0, std::memory_order_relaxed);
    ep->remote_tail = 0;
  };

  auto try_once = [&](bool do_pad) -> uint32_t {
    uint32_t t = ep->remote_tail;
    if (need > sz - t) {
      if (free_bytes(t) < (sz - t) + need) return UINT32_MAX;
      if (do_pad) write_wrap_pad(t);
      else ep->remote_tail = 0;
      t = 0;
    }
    if (free_bytes(t) < need) return UINT32_MAX;
    return t;
  };

  uint32_t off = try_once(true);
  if (off != UINT32_MAX) return off;

  // §4.1 fallback: RDMA Read peer Head (authoritative). Required for o=1
  // where waiters stop posting, so request piggybacks go stale.
  refresh_remote_head(ep);
  off = try_once(true);
  if (off != UINT32_MAX) return off;

  // Spin until the peer consumes. Drop send_mu periodically so other threads
  // (credit poller / other QP leaders) and the peer can make progress —
  // holding the lock across an infinite spin deadlocks req/resp rings.
  // Do NOT call poll_credits here: it re-locks send_mu (non-recursive).
  // Client helpers only try-lock resp rings so we never block behind waiters.
  // Resp-path (server→client): under o=1 all client threads may be in
  // wait_rpc with no request piggybacks — Head refresh is the only free-space
  // signal. Poll it more often than the request-path cadence.
  const uint64_t refresh_mask = for_req ? 0x3fffull : 0x3ffull;
  for (uint64_t spin = 0;; ++spin) {
    if (max_spins && spin >= max_spins) return UINT32_MAX;
    if ((spin & refresh_mask) == 0) {
      send_lk.unlock();
      // Rare: only try-drain resp rings (no send-CQ steal / all-QP renew spam).
      if (!is_server) poll_responses_try();
      std::this_thread::sleep_for(
          std::chrono::microseconds(for_req ? 50 : 20));
      send_lk.lock();
      refresh_remote_head(ep);
    }
    off = try_once(true);
    if (off != UINT32_MAX) return off;
    if ((spin & 0xfffff) == 0)
      FLOCK_LOG("remote_alloc wait qp%u need=%u head=%u tail=%u for_req=%d",
                ep->id, need, ep->remote_head, ep->remote_tail, (int)for_req);
    cpu_relax();
  }
}

bool ConnHandle::send_coalesced_rpc(QpEndpoint* ep, TcqNode** nodes,
                                    uint16_t n) {
  uint32_t lens[kMaxCoalesce];
  for (uint16_t i = 0; i < n; ++i) lens[i] = nodes[i]->payload_len;
  const uint32_t total = static_cast<uint32_t>(msg_bytes(n, lens));
  const uint32_t sz = cfg.ring_bytes;

  // Check credits first (no subtract yet). Subtract only after ring alloc
  // succeeds — otherwise a blocked remote_alloc permanently burns credits and
  // livelocks sibling leaders on the same QP (fig11 L1024).
  std::unique_lock<std::mutex> send_lk(ep->send_mu);
  {
    int32_t cur = ep->credit.credits.load(std::memory_order_acquire);
    if (cur < static_cast<int32_t>(n)) {
      send_lk.unlock();
      maybe_renew_credits(ep);
      if (!is_server) poll_responses_try();
      return false;
    }
  }
  uint32_t off = remote_alloc(ep, total, true, send_lk, /*max_spins=*/500'000);
  if (off == UINT32_MAX) {
    send_lk.unlock();
    maybe_renew_credits(ep);
    if (!is_server) poll_responses_try();
    return false;
  }
  // Re-check credits after alloc (another leader may have raced while we
  // dropped send_mu inside remote_alloc). Refund-free: just fail the alloc
  // slot by not advancing if we can't reserve — but tail not published yet.
  {
    int32_t cur = ep->credit.credits.load(std::memory_order_acquire);
    if (cur < static_cast<int32_t>(n)) {
      // Leave remote_tail unchanged; slot unused (no WRITE posted).
      send_lk.unlock();
      return false;
    }
    ep->credit.credits.fetch_sub(static_cast<int32_t>(n),
                                 std::memory_order_acq_rel);
  }
  ep->remote_tail = (off + total) % sz; // reserve slot before unlocking

  // Zero-copy staging: assemble directly in registered local_req MR, then
  // RDMA Write that region to the remote ring (single DMA, no extra bounce).
  char* base = ep->local_req.data() + off;
  auto* hdr = reinterpret_cast<MsgHeader*>(base);
  hdr->total_len = total;
  hdr->num_msgs = n;
  hdr->flags = 0;
  hdr->canary = make_canary();
  hdr->head_piggy = ep->local_resp.head();
  hdr->credits = 0;
  hdr->reserved = 0;

  char* cursor = base + sizeof(MsgHeader);
  for (uint16_t i = 0; i < n; ++i) {
    auto* meta = reinterpret_cast<MsgMeta*>(cursor);
    meta->data_len = nodes[i]->payload_len;
    meta->thread_id = nodes[i]->thread_id;
    meta->rpc_id = nodes[i]->rpc_id;
    meta->seq_id = nodes[i]->seq_id;
    cursor += sizeof(MsgMeta);
    nodes[i]->slot_ptr = cursor;
    // Leader copies every payload itself. Waiting for followers' copy_done
    // deadlocks under o=1 × many threads: leaders busy-wait (or even park)
    // while followers sleep in follower_park before observing slot_ready
    // (fig10_with_o1 hang; fig10_without_o1 / max_coalesce=1 OK). Payloads
    // live in each thread's Slot::req_buf until wait_rpc finishes.
    if (nodes[i]->payload && nodes[i]->payload_len)
      std::memcpy(cursor, nodes[i]->payload, nodes[i]->payload_len);
    nodes[i]->copy_done.store(true, std::memory_order_release);
    nodes[i]->slot_ready.store(true, std::memory_order_release);
    cursor += nodes[i]->payload_len;
  }
  *reinterpret_cast<uint64_t*>(base + total - sizeof(uint64_t)) = hdr->canary;

  post_selective_write(ep, reinterpret_cast<uint64_t>(base),
                       ep->local_req.lkey(), ep->remote_req.addr + off,
                       ep->remote_req.rkey, total, kWrIdRpcMask | ep->id);
  // Keep §7 selective on the data WR. If it was unsignaled, post a small
  // signaled WRITE as a barrier before publishing done: RC ordering makes
  // its CQE prove the data DMA finished. Skipping this under t48@11 o=1
  // coalesce left requests in-SQ while followers waited in wait_rpc
  // (server never saw canaries; client peek=0). Forcing the *data* WR to
  // signal is not enough — the first WR after a natural signal can still
  // leave unsignaled>0 with no wait.
  if (ep->unsignaled.load(std::memory_order_relaxed) > 0) {
    const uint64_t flush_id = kWrIdRpcMask | 0xF00 | ep->id;
    FLOCK_CHECK(post_write(ep->qp, reinterpret_cast<uint64_t>(base),
                           ep->local_req.lkey(), ep->remote_req.addr + off,
                           ep->remote_req.rkey,
                           static_cast<uint32_t>(sizeof(MsgHeader)),
                           /*signal=*/true, flush_id),
                "req flush");
    ibv_wc wc{};
    for (uint64_t sp = 0;;) {
      while (poll_cq(ep->send_cq, 1, &wc) == 0) {
        if ((++sp & 1023) == 0) std::this_thread::yield();
        else cpu_relax();
      }
      if ((wc.wr_id & 0xF00000000ULL) != kWrIdRpcMask) {
        ep->unsignaled.store(0, std::memory_order_relaxed);
        continue;
      }
      break;
    }
    FLOCK_CHECK(wc.status == IBV_WC_SUCCESS, "req flush wc %d", wc.status);
    ep->unsignaled.store(0, std::memory_order_relaxed);
  }
  send_lk.unlock();

  ep->credit.record_coalesce(n);
  maybe_renew_credits(ep);
  return true;
}

// §4.2: leader coalesces one batch then hands off — does NOT recurse
void ConnHandle::leader_rpc_batch(QpEndpoint* ep, TcqNode* head) {
  TcqNode* batch[kMaxCoalesce];
  uint16_t n = 0;
  TcqNode* cur = head;

  while (cur && n < cfg.max_coalesce) {
    if (cur->kind != TcqNode::Kind::Rpc) break;
    batch[n++] = cur;
    TcqNode* nxt = nullptr;
    for (int w = 0; w < 32; ++w) {
      nxt = cur->next.load(std::memory_order_acquire);
      if (nxt) break;
      cpu_relax();
    }
    if (!nxt) break;
    cur = nxt;
  }

  // Shrink batch to available credits; leftovers stay on the TCQ.
  int spins = 0;
  for (;;) {
    int32_t cred = ep->credit.credits.load(std::memory_order_acquire);
    if (cred >= 1) {
      uint16_t send_n =
          std::min(n, static_cast<uint16_t>(std::min<int32_t>(cred, n)));
      if (send_coalesced_rpc(ep, batch, send_n)) {
        // CRITICAL: swing/promote BEFORE done=true. With o=1 a follower in
        // this batch returns from submit as soon as done is set, finishes
        // wait_rpc, and reuses the same TcqNode — enqueue() clears
        // last->next. If we swing_or_next(last) after that, we spin forever
        // on a nullptr next (fig10_with_o1 / t32_o1 hang; --no-coalesce OK
        // because n=1 last is the leader's own node, not yet reused).
        TcqNode* last = batch[send_n - 1];
        TcqNode* rest = nullptr;
        if (send_n < n) {
          rest = batch[send_n];
        } else {
          rest = ep->tcq.swing_or_next(last);
        }
        for (uint16_t i = 0; i < send_n; ++i)
          batch[i]->done.store(true, std::memory_order_release);
        if (rest)
          rest->promote_leader.store(true, std::memory_order_release);
        return;
      }
    }
    maybe_renew_credits(ep);
    // Rare try-drain only — every-spin try_lock stampeded resp_disp under
    // 23×48 credit gaps and left responses sitting (server idle, 15/23 done).
    if (!is_server && (spins & 63) == 0) poll_responses_try();
    ++spins;

    // Inactive QP: escape even if residual credits remain (grant=0 renews
    // leave stale credits that blocked the old credits<1 escape).
    const bool inactive =
        !ep->credit.active.load(std::memory_order_acquire);
    if (inactive && spins >= 32) {
      // Prefer lowest-index active QP (Eq.1 keeps [0, n_active) alive).
      QpEndpoint* nep = nullptr;
      for (auto& q : qps) {
        if (q.get() != ep &&
            q->credit.active.load(std::memory_order_acquire)) {
          nep = q.get();
          break;
        }
      }
      if (!nep) {
        // No alternate yet — wait for Eq.1 to reactivate a QP.
        if ((spins % 2000) == 0)
          FLOCK_LOG("leader stranded on inactive qp%u", ep->id);
        std::this_thread::sleep_for(std::chrono::microseconds(50));
        continue;
      }
      TcqNode* rest = ep->tcq.swing_or_next(batch[n - 1]);
      if (rest)
        rest->promote_leader.store(true, std::memory_order_release);
      // Re-home the whole batch onto nep as ONE chain. Calling
      // submit_rpc_node() per node was wrong: the first becomes leader and
      // coalesces siblings, then the loop re-submits those already-sent
      // nodes → duplicate seq on the wire → pending-miss + stuck waiters
      // (t48_o1 under inactive-QP escape).
      for (uint16_t i = 0; i < n; ++i) {
        TcqNode* nd = batch[i];
        nd->next.store(nullptr, std::memory_order_relaxed);
        nd->promote_leader.store(false, std::memory_order_relaxed);
        nd->copy_done.store(false, std::memory_order_relaxed);
        nd->slot_ready.store(false, std::memory_order_relaxed);
        nd->done.store(false, std::memory_order_relaxed);
        ThreadLocalCtx* tls = nullptr;
        if (nd->thread_id < kMaxThreads)
          tls = threads[nd->thread_id].load(std::memory_order_acquire);
        if (tls) {
          tls->assigned_qp = nep->id;
          tls->target_qp = nep->id;
          tls->migrate_pending.store(false, std::memory_order_release);
          tid_to_qp[tls->tid] = nep->id;
        }
      }
      const bool lead = nep->tcq.enqueue(batch[0]);
      FLOCK_CHECK(lead, "inactive escape expected leader");
      for (uint16_t i = 1; i < n; ++i) {
        const bool became_leader = nep->tcq.enqueue(batch[i]);
        FLOCK_CHECK(!became_leader, "inactive escape mid-batch leader");
      }
      run_as_leader(nep, batch[0]);
      return;
    }

    if ((spins % 2000) == 0)
      FLOCK_LOG("leader credit wait qp%u credits=%d batch=%u active=%d "
                "renew=%d unsig=%u head=%u tail=%u",
                ep->id, ep->credit.credits.load(), n, (int)!inactive,
                (int)ep->credit_renew_inflight.load(std::memory_order_relaxed),
                ep->unsignaled.load(std::memory_order_relaxed), ep->remote_head,
                ep->remote_tail);
    // Park like followers once the gap persists — credit livelock + busy
    // leaders starve resp_disp, which is what refills credits via piggy/ACK.
    if (spins < 64)
      cpu_relax();
    else
      follower_park(spins);
  }
}

void ConnHandle::leader_mem_batch(QpEndpoint* ep, TcqNode* head) {
  TcqNode* batch[kMaxCoalesce];
  uint16_t n = 0;
  TcqNode* cur = head;
  while (cur && n < cfg.max_coalesce && cur->kind == TcqNode::Kind::Memory) {
    batch[n++] = cur;
    TcqNode* nxt = cur->next.load(std::memory_order_acquire);
    if (!nxt) break;
    cur = nxt;
  }
  for (uint16_t i = 0; i + 1 < n; ++i)
    batch[i]->mem_wr->next = batch[i + 1]->mem_wr;
  batch[n - 1]->mem_wr->next = nullptr;
  batch[n - 1]->mem_wr->send_flags |= IBV_SEND_SIGNALED;

  {
    std::lock_guard<std::mutex> g(ep->send_mu);
    FLOCK_CHECK(post_wr_chain(ep->qp, batch[0]->mem_wr), "mem chain");
    ibv_wc wc{};
    while (poll_cq(ep->send_cq, 1, &wc) == 0) cpu_relax();
    FLOCK_CHECK(wc.status == IBV_WC_SUCCESS, "mem wc %d", wc.status);
    ep->unsignaled.store(0, std::memory_order_relaxed);
  }

  // Swing before done — same TcqNode reuse race as leader_rpc_batch.
  TcqNode* rest = ep->tcq.swing_or_next(batch[n - 1]);
  for (uint16_t i = 0; i < n; ++i)
    batch[i]->done.store(true, std::memory_order_release);
  if (rest)
    rest->promote_leader.store(true, std::memory_order_release);
}

void ConnHandle::run_as_leader(QpEndpoint* ep, TcqNode* head) {
  if (head->kind == TcqNode::Kind::Memory)
    leader_mem_batch(ep, head);
  else
    leader_rpc_batch(ep, head);
}

static ThreadLocalCtx::Slot* alloc_slot(ThreadLocalCtx* tls) {
  for (;;) {
    for (uint32_t i = 0; i < kMaxOutstanding; ++i) {
      bool exp = false;
      if (tls->slots[i].in_use.compare_exchange_strong(
              exp, true, std::memory_order_acq_rel))
        return &tls->slots[i];
    }
    cpu_relax();
  }
}

// Park TCQ followers hard. Under t48@11 (~5 threads/QP) even mild spinning
// across 23 processes starves the dedicated resp_disp; o=1 then fills the
// server resp ring (head stuck at 0) and livelocks.
static void follower_park(uint64_t spins) {
  if (spins < 32) {
    cpu_relax();
    return;
  }
  if (spins < 128) {
    std::this_thread::yield();
    return;
  }
  std::this_thread::sleep_for(
      std::chrono::microseconds(spins < 512 ? 20 : 100));
}

static void submit_rpc_node(ConnHandle* self, QpEndpoint* ep, TcqNode& node) {
  const auto submit_t0 = std::chrono::steady_clock::now();
  auto maybe_dump_submit = [&](const char* where) {
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - submit_t0)
                        .count();
    if (ms < 2000) return;
    FLOCK_LOG("submit stall (%s) tid=%u seq=%u qp%u credits=%d done=%d "
              "slot=%d promote=%d renew=%d unsig=%u",
              where, node.thread_id, node.seq_id, ep->id,
              ep->credit.credits.load(std::memory_order_relaxed),
              (int)node.done.load(std::memory_order_relaxed),
              (int)node.slot_ready.load(std::memory_order_relaxed),
              (int)node.promote_leader.load(std::memory_order_relaxed),
              (int)ep->credit_renew_inflight.load(std::memory_order_relaxed),
              ep->unsignaled.load(std::memory_order_relaxed));
  };
  // §8.3.1 FaRM-like: exclusive spinlock around a single-RPC post (no TCQ).
  if (self->cfg.use_spinlock) {
    std::lock_guard<std::mutex> farm(ep->farm_mu);
    TcqNode* batch[1] = {&node};
    int spins = 0;
    while (!self->send_coalesced_rpc(ep, batch, 1)) {
      if (!self->is_server) self->poll_responses_try();
      if ((++spins % 2000) == 0) {
        maybe_dump_submit("farm");
        std::this_thread::sleep_for(std::chrono::microseconds(50));
      } else
        cpu_relax();
    }
    node.done.store(true, std::memory_order_release);
    return;
  }
  const bool is_leader = ep->tcq.enqueue(&node);
  if (is_leader) {
    self->run_as_leader(ep, &node);
    return;
  }
  // Followers must not busy-spin: under o=1 + high threads a stuck leader
  // otherwise burns all cores and starves the response dispatcher.
  uint64_t spins = 0;
  while (true) {
    if (node.promote_leader.load(std::memory_order_acquire)) {
      node.promote_leader.store(false, std::memory_order_relaxed);
      self->run_as_leader(ep, &node);
      break;
    }
    if (node.slot_ready.load(std::memory_order_acquire)) {
      if (node.payload && node.payload_len && node.slot_ptr)
        std::memcpy(node.slot_ptr, node.payload, node.payload_len);
      node.copy_done.store(true, std::memory_order_release);
      spins = 0;
      while (!node.done.load(std::memory_order_acquire)) {
        if (node.promote_leader.load(std::memory_order_acquire)) {
          node.promote_leader.store(false);
          self->run_as_leader(ep, &node);
          break;
        }
        // Rare help only — followers must not contend with resp_disp.
        if ((++spins & 8191) == 0) {
          maybe_dump_submit("follower-done");
          self->poll_responses_try();
        }
        follower_park(spins);
      }
      break;
    }
    if (node.done.load(std::memory_order_acquire)) break;
    if ((++spins & 8191) == 0) {
      maybe_dump_submit("follower-slot");
      self->poll_responses_try();
    }
    follower_park(spins);
  }
}

int ConnHandle::send_rpc_async(uint16_t rpc_id, const void* data, uint32_t len,
                               uint32_t* out_seq) {
  FLOCK_CHECK(len <= kMaxPayload, "payload too large");
  auto* tls = register_thread();
  auto* ep = pick_qp(tls);
  auto* slot = alloc_slot(tls);

  uint32_t seq = ++tls->seq;
  slot->seq = seq;
  slot->resp_len = 0;
  slot->submitted.store(false, std::memory_order_relaxed);
  slot->resp_ready.store(false, std::memory_order_relaxed);
  std::memcpy(slot->req_buf, data, len);

  auto pend = std::make_unique<ThreadLocalCtx::Pending>();
  pend->buf = slot->resp_buf;
  pend->cap = kMaxPayload;
  pend->ready.store(false, std::memory_order_relaxed);
  pend->len = 0;
  pend->slot = slot;
  {
    std::lock_guard<std::mutex> g(tls->pending_mu);
    tls->pending[seq] = std::move(pend);
  }

  TcqNode& node = slot->node;
  node.kind = TcqNode::Kind::Rpc;
  node.payload = slot->req_buf;
  node.payload_len = len;
  node.thread_id = tls->tid;
  node.rpc_id = rpc_id;
  node.seq_id = seq;
  node.resp_buf = slot->resp_buf;
  node.resp_cap = kMaxPayload;
  node.mem_wr = nullptr;
  tls->record_size(len);
  tls->outstanding.fetch_add(1, std::memory_order_acq_rel);

  submit_rpc_node(this, ep, node);
  slot->submitted.store(true, std::memory_order_release);
  if (out_seq) *out_seq = seq;
  return 0;
}

int ConnHandle::wait_rpc(uint32_t seq, void* resp_buf, uint32_t resp_cap,
                         uint32_t* resp_len) {
  auto* tls = register_thread();
  ThreadLocalCtx::Pending* pend_ptr = nullptr;
  ThreadLocalCtx::Slot* slot = nullptr;
  {
    std::lock_guard<std::mutex> g(tls->pending_mu);
    auto it = tls->pending.find(seq);
    FLOCK_CHECK(it != tls->pending.end(), "unknown seq %u", seq);
    pend_ptr = it->second.get();
    slot = pend_ptr->slot;
  }
  // o=1 under 23×48: never blocking-drain from waiters (stampedes resp_mu and
  // starves resp_disp — that hung even t32). Try-lock help + park on CV so the
  // dedicated dispatcher / client_bg can finish the ring; atomic ready covers
  // notify races.
  {
    uint64_t spins = 0;
    const auto t0 = std::chrono::steady_clock::now();
    bool dumped = false;
    while (!pend_ptr->ready.load(std::memory_order_acquire)) {
      int got = poll_responses_try();
      if (pend_ptr->ready.load(std::memory_order_acquire)) break;
      if (got > 0) {
        cpu_relax();
        continue; // progress for peers — keep helping briefly
      }
      if ((++spins & 63) == 0) {
        for (auto& ep : qps) maybe_renew_credits(ep.get());
      }
      {
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        // t48@11 coalesce: if resp_disp lags, a rare blocking drain recovers
        // without the every-wakeup try_lock stampede that hung t32.
        if (ms >= 500 && (spins & 4095) == 0) poll_responses();
        if (!dumped && ms > 2000) {
          dumped = true;
          for (auto& ep : qps) {
            MsgHeader* rh = nullptr;
            {
              std::unique_lock<std::mutex> rl(ep->resp_mu, std::try_to_lock);
              if (rl.owns_lock()) rh = ep->local_resp.try_poll();
            }
            FLOCK_LOG(
                "wait_rpc stall tid=%u seq=%u qp%u credits=%d active=%d "
                "renew=%d unsig=%u req_h=%u req_t=%u resp_h=%u peek=%d "
                "out=%u",
                tls->tid, seq, ep->id,
                ep->credit.credits.load(std::memory_order_relaxed),
                (int)ep->credit.active.load(std::memory_order_relaxed),
                (int)ep->credit_renew_inflight.load(std::memory_order_relaxed),
                ep->unsignaled.load(std::memory_order_relaxed), ep->remote_head,
                ep->remote_tail, ep->local_resp.head(), rh ? 1 : 0,
                tls->outstanding.load(std::memory_order_relaxed));
          }
        }
      }
      std::unique_lock<std::mutex> lk(pend_ptr->mu);
      if (pend_ptr->ready.load(std::memory_order_acquire)) break;
      // Park hard: spinning waiters were the resp_disp starvation source.
      pend_ptr->cv.wait_for(lk, std::chrono::microseconds(200));
    }
    std::lock_guard<std::mutex> lk(pend_ptr->mu);
    if (resp_buf && pend_ptr->len) {
      uint32_t n = std::min(pend_ptr->len, resp_cap);
      std::memcpy(resp_buf, pend_ptr->buf, n);
      if (resp_len) *resp_len = n;
    } else if (resp_len) {
      *resp_len = pend_ptr->len;
    }
  }
  {
    std::lock_guard<std::mutex> g(tls->pending_mu);
    tls->pending.erase(seq);
  }
  if (slot) slot->in_use.store(false, std::memory_order_release);
  tls->outstanding.fetch_sub(1, std::memory_order_acq_rel);
  return 0;
}

int ConnHandle::send_rpc(uint16_t rpc_id, const void* data, uint32_t len,
                         void* resp_buf, uint32_t resp_cap,
                         uint32_t* resp_len) {
  uint32_t seq = 0;
  send_rpc_async(rpc_id, data, len, &seq);
  return wait_rpc(seq, resp_buf, resp_cap, resp_len);
}

int ConnHandle::mem_op(ibv_send_wr* wr, uint64_t wr_id_tag) {
  auto* tls = register_thread();
  auto* ep = pick_qp(tls);
  wr->wr_id = wr_id_tag;

  TcqNode& node = tls->mem_node;
  node.kind = TcqNode::Kind::Memory;
  node.mem_wr = wr;
  node.payload = nullptr;
  node.payload_len = 0;
  node.thread_id = tls->tid;
  node.seq_id = ++tls->seq;

  const bool is_leader = ep->tcq.enqueue(&node);
  if (is_leader) {
    run_as_leader(ep, &node);
  } else {
    while (true) {
      if (node.promote_leader.load(std::memory_order_acquire)) {
        node.promote_leader.store(false);
        run_as_leader(ep, &node);
        break;
      }
      if (node.done.load(std::memory_order_acquire)) break;
      cpu_relax();
    }
  }
  return 0;
}

int ConnHandle::poll_responses_try() {
  int delivered = 0;
  for (auto& ep : qps) {
    std::unique_lock<std::mutex> lk(ep->resp_mu, std::try_to_lock);
    if (!lk.owns_lock()) continue;
    delivered += drain_resp_ring(this, ep.get());
  }
  return delivered;
}

int ConnHandle::poll_responses() {
  int delivered = 0;
  for (auto& ep : qps) {
    std::lock_guard<std::mutex> lk(ep->resp_mu);
    delivered += drain_resp_ring(this, ep.get());
  }
  return delivered;
}

bool ConnHandle::post_credit_ack(QpEndpoint* ep, uint32_t grant) {
  uint32_t total =
      static_cast<uint32_t>(sizeof(MsgHeader) + sizeof(uint64_t));
  std::unique_lock<std::mutex> send_lk(ep->send_mu);
  uint32_t off =
      remote_alloc(ep, total, false, send_lk, /*max_spins=*/100'000);
  if (off == UINT32_MAX) return false;
  char* base = ep->local_resp.data() + off;
  auto* hdr = reinterpret_cast<MsgHeader*>(base);
  hdr->total_len = total;
  hdr->num_msgs = 0;
  hdr->flags = kFlagCreditAck;
  if (!ep->credit.active.load(std::memory_order_acquire))
    hdr->flags |= kFlagInactiveQP;
  hdr->canary = make_canary();
  hdr->head_piggy = ep->local_req.head();
  hdr->credits = grant;
  hdr->reserved = 0;
  *reinterpret_cast<uint64_t*>(base + total - 8) = hdr->canary;
  // §7: credit ACK shares the resp SQ — selective signal with RPC WRs.
  const uint64_t wr_id = kWrIdCredMask | 1 | ep->id;
  if (!post_selective_write_ex(ep, reinterpret_cast<uint64_t>(base),
                               ep->local_resp.lkey(),
                               ep->remote_resp.addr + off,
                               ep->remote_resp.rkey, total, wr_id,
                               /*wait_ok_soft=*/true)) {
    FLOCK_LOG("credit ack post failed qp%u", ep->id);
    return false;
  }
  ep->remote_tail = (off + total) % cfg.ring_bytes;
  return true;
}

bool ConnHandle::send_coalesced_resp(QpEndpoint* ep,
                                     const std::vector<RpcRequest>& reqs,
                                     const std::vector<RpcResponse>& resps,
                                     uint32_t credits_grant) {
  const uint16_t n = static_cast<uint16_t>(reqs.size());
  uint32_t lens[kMaxCoalesce];
  for (uint16_t i = 0; i < n; ++i) lens[i] = resps[i].len;
  const uint32_t total = static_cast<uint32_t>(msg_bytes(n, lens));
  const uint32_t sz = cfg.ring_bytes;

  std::unique_lock<std::mutex> send_lk(ep->send_mu);
  // Bounded: unbounded wait here wedged a whole dispatcher shard under
  // t48_o1 (resp ring full, head=0) so sibling QPs stopped being polled.
  // Return false and let the dispatcher retry after the client drains.
  uint32_t off =
      remote_alloc(ep, total, false, send_lk, /*max_spins=*/250'000);
  if (off == UINT32_MAX) {
    static std::atomic<uint64_t> resp_full{0};
    uint64_t c = resp_full.fetch_add(1, std::memory_order_relaxed) + 1;
    if ((c & 0x3ff) == 1)
      FLOCK_LOG("resp alloc full qp%u need=%u head=%u tail=%u n=%llu", ep->id,
                total, ep->remote_head, ep->remote_tail,
                (unsigned long long)c);
    return false;
  }

  char* base = ep->local_resp.data() + off;
  auto* hdr = reinterpret_cast<MsgHeader*>(base);
  hdr->total_len = total;
  hdr->num_msgs = n;
  hdr->flags = kFlagCreditAck;
  if (!ep->credit.active.load(std::memory_order_acquire))
    hdr->flags |= kFlagInactiveQP;
  hdr->canary = make_canary();
  hdr->head_piggy = ep->local_req.head();
  hdr->credits = credits_grant;
  hdr->reserved = 0;

  char* cursor = base + sizeof(MsgHeader);
  for (uint16_t i = 0; i < n; ++i) {
    auto* meta = reinterpret_cast<MsgMeta*>(cursor);
    meta->data_len = resps[i].len;
    meta->thread_id = reqs[i].thread_id;
    meta->rpc_id = reqs[i].rpc_id;
    meta->seq_id = reqs[i].seq_id;
    cursor += sizeof(MsgMeta);
    if (resps[i].data && resps[i].data != cursor && resps[i].len)
      std::memcpy(cursor, resps[i].data, resps[i].len);
    cursor += resps[i].len;
  }
  *reinterpret_cast<uint64_t*>(base + total - sizeof(uint64_t)) = hdr->canary;

  // §7: selective signaling on the response path (same policy as client
  // request WRs). Ring reuse is gated by remote_head, which only advances
  // after the client observes the canary — so unsignaled posts are safe
  // for local_resp buffer lifetime. SQ slots are reclaimed every
  // kSelectiveSignalPeriod signaled WRs.
  //
  // Once the WRITE is posted, never return false: poll_requests_one would leave
  // the req header un-consumed and resend the same seq. The client already
  // completed that RPC (pending erased) → "drop resp pending miss", and the
  // stuck req head blocks every later request on this QP (t48_o1 7/23).
  const uint64_t wr_id = kWrIdRpcMask | 0xB0 | ep->id;
  if (!post_selective_write_ex(ep, reinterpret_cast<uint64_t>(base),
                               ep->local_resp.lkey(),
                               ep->remote_resp.addr + off,
                               ep->remote_resp.rkey, total, wr_id,
                               /*wait_ok_soft=*/true)) {
    FLOCK_LOG("resp write post failed qp%u", ep->id);
    return false;
  }
  ep->remote_tail = (off + total) % sz;
  return true;
}

int ConnHandle::poll_requests_one(QpEndpoint* ep) {
  std::vector<RpcRequest> reqs;
  std::vector<RpcResponse> resps;

  // try_poll() always returns the current Head message. Do NOT loop it
  // without consume — that re-parsed the same RPC up to max_coalesce times.
  MsgHeader* hdr = ep->local_req.try_poll();
  if (!hdr) return 0;
  // Never regress remote_head with a stale piggy from a stuck/old request.
  adopt_remote_head(ep, hdr->head_piggy, cfg.ring_bytes);

  if (hdr->num_msgs == 0 || hdr->num_msgs > cfg.max_coalesce ||
      hdr->total_len < sizeof(MsgHeader) + sizeof(uint64_t) ||
      hdr->total_len > ep->local_req.size()) {
    ep->local_req.consume(hdr);
    return 0;
  }

  const char* msg_end =
      reinterpret_cast<char*>(hdr) + hdr->total_len - sizeof(uint64_t);
  char* cursor = reinterpret_cast<char*>(hdr) + sizeof(MsgHeader);
  for (uint16_t i = 0; i < hdr->num_msgs && reqs.size() < cfg.max_coalesce;
       ++i) {
    if (cursor + sizeof(MsgMeta) > msg_end) break;
    auto* meta = reinterpret_cast<MsgMeta*>(cursor);
    cursor += sizeof(MsgMeta);
    if (meta->data_len > kMaxPayload || cursor + meta->data_len > msg_end)
      break;
    RpcRequest req;
    req.thread_id = meta->thread_id;
    req.rpc_id = meta->rpc_id;
    req.seq_id = meta->seq_id;
    req.data = cursor; // zero-copy into ring
    req.len = meta->data_len;
    cursor += meta->data_len;
    reqs.push_back(req);
  }
  if (reqs.empty()) {
    ep->local_req.consume(hdr);
    return 0;
  }

  resps.resize(reqs.size());
  std::vector<std::unique_ptr<WorkerJob>> jobs;
  if (cfg.num_rpc_workers > 0) {
    jobs.reserve(reqs.size());
    for (size_t i = 0; i < reqs.size(); ++i) {
      auto job = std::make_unique<WorkerJob>();
      job->req = reqs[i];
      job->resp.data = job->storage;
      job->resp.cap = kMaxPayload;
      job->resp.len = 0;
      job->handler = (reqs[i].rpc_id < kMaxHandlers)
                         ? &handlers[reqs[i].rpc_id]
                         : nullptr;
      job->done.store(false);
      {
        std::lock_guard<std::mutex> g(job_mu);
        job_q.push(job.get());
      }
      job_cv.notify_one();
      jobs.push_back(std::move(job));
    }
    for (size_t i = 0; i < jobs.size(); ++i) {
      while (!jobs[i]->done.load(std::memory_order_acquire)) cpu_relax();
      resps[i] = jobs[i]->resp;
    }
  } else {
    for (size_t i = 0; i < reqs.size(); ++i) {
      auto* buf = new char[kMaxPayload];
      resps[i].data = buf;
      resps[i].cap = kMaxPayload;
      resps[i].len = 0;
      if (reqs[i].rpc_id < kMaxHandlers && handlers[reqs[i].rpc_id])
        handlers[reqs[i].rpc_id](reqs[i], resps[i]);
      else {
        resps[i].len = std::min(reqs[i].len, resps[i].cap);
        std::memcpy(buf, reqs[i].data, resps[i].len);
      }
    }
  }

  last_req_ns.store(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now().time_since_epoch())
              .count()),
      std::memory_order_relaxed);

  // Send BEFORE consume. If the resp ring is full, leave the request in place
  // and retry on the next poll — consuming first then blocking forever was the
  // t48_o1 shard livelock (for_req=0 remote_alloc, head stuck at 0).
  if (!send_coalesced_resp(ep, reqs, resps,
                           static_cast<uint32_t>(reqs.size()))) {
    if (cfg.num_rpc_workers == 0) {
      for (auto& r : resps) delete[] static_cast<char*>(r.data);
    }
    // Resp ring full: back off so credit bg / peer can run; leave hdr for retry.
    std::this_thread::sleep_for(std::chrono::microseconds(20));
    return 0;
  }
  ep->local_req.consume(hdr);

  if (qp_sched)
    qp_sched->note_activity(sender_id, static_cast<uint32_t>(reqs.size()));

  if (cfg.num_rpc_workers == 0) {
    for (auto& r : resps) delete[] static_cast<char*>(r.data);
  }
  return static_cast<int>(reqs.size());
}

int ConnHandle::poll_requests() {
  int processed = 0;
  for (auto& ep : qps)
    processed += poll_requests_one(ep.get());
  return processed;
}

int ConnHandle::poll_credits() {
  // Two-phase: (1) drain recv CQ + re-post RQ for every credit IMM before any
  // slow ACK WRITE. Interleaving remote_alloc/ACK with polling let farm4/high
  // fan-in empty the RQ and trip IBV_WC_RNR_RETRY_EXC_ERR on the client.
  int n = 0;

  for (auto& ep : qps) {
    for (;;) {
      ibv_wc wcs[64];
      int m = poll_cq(ep->recv_cq, 64, wcs);
      if (m <= 0) break;
      for (int i = 0; i < m; ++i) {
        // Always return the RQ slot, even on WC error — otherwise depth leaks.
        if (wcs[i].wr_id < kQPDepth) {
          post_recv(ep->qp,
                    reinterpret_cast<uint64_t>(ep->recv_bufs.data() +
                                               wcs[i].wr_id * 64),
                    ep->recv_mr->lkey, 64, wcs[i].wr_id);
        }
        if (wcs[i].status != IBV_WC_SUCCESS) continue;
        if (wcs[i].opcode != IBV_WC_RECV_RDMA_WITH_IMM) continue;
        // Snapshot before the next RDMA Write-with-imm overwrites credit_scratch.
        CreditRequest req =
            *reinterpret_cast<CreditRequest*>(ep->credit_scratch);
        uint32_t grant = 0;
        if (qp_sched) {
          uint32_t active = 1;
          grant = qp_sched->on_credit_renew(sender_id, req.qp_local_id,
                                            req.coalescing_median,
                                            req.credits_wanted, &active);
          for (size_t qi = 0; qi < qps.size(); ++qi)
            qps[qi]->credit.active.store(qi < active,
                                         std::memory_order_release);
        } else {
          grant = req.credits_wanted;
        }
        deferred_acks_.push_back({ep.get(), grant});
        ++n;
      }
    }
  }

  // Phase 2: ACK renews (incl. previously deferred). Persist on resp-ring full
  // so grants are not dropped — client_make_progress eventually frees space.
  std::vector<DeferredAck> still;
  still.reserve(deferred_acks_.size());
  for (auto& pg : deferred_acks_) {
    if (!pg.ep) continue;
    if (!post_credit_ack(pg.ep, pg.grant)) {
      FLOCK_LOG("credit ack deferred qp%u grant=%u (resp ring full)",
                pg.ep->id, pg.grant);
      still.push_back(pg);
    }
  }
  deferred_acks_.swap(still);
  return n;
}

void ConnHandle::server_bg_loop() {
  using clock = std::chrono::steady_clock;
  auto last = clock::now();
  while (run_bg.load(std::memory_order_acquire)) {
    // Fast clients fl_close while stragglers still run. Stopping their
    // dispatcher shards frees cores for the rest — but a lone MSG_PEEK FIN
    // while RPCs are still flowing (fig11 L1024) killed live senders and
    // left 21/23 done. Require sustained FIN + no recent request activity.
    if (conn_fd >= 0) {
      char peek = 0;
      ssize_t r = ::recv(conn_fd, &peek, 1, MSG_PEEK | MSG_DONTWAIT);
      if (r == 0) {
        const uint32_t hints = fin_hints.fetch_add(1, std::memory_order_relaxed) + 1;
        const uint64_t now_ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                clock::now().time_since_epoch())
                .count());
        const uint64_t last_ns = last_req_ns.load(std::memory_order_relaxed);
        const bool idle = (last_ns == 0) || (now_ns - last_ns > 100'000'000ull);
        if (hints >= 5 && idle) {
          FLOCK_LOG("peer closed sender_id=%u — stop workers (hints=%u idle)",
                    sender_id, hints);
          if (qp_sched) qp_sched->unregister_sender(sender_id);
          run_bg.store(false, std::memory_order_release);
          break;
        }
        if (hints == 1 || (hints % 32) == 0) {
          FLOCK_LOG("peer FIN hint sender_id=%u n=%u idle=%d age_ms=%llu",
                    sender_id, hints, (int)idle,
                    last_ns ? (unsigned long long)((now_ns - last_ns) / 1'000'000ull)
                            : 0ull);
        }
        // Free AQP early once FIN looks real, but keep pollers until idle.
        if (hints >= 2 && qp_sched) qp_sched->unregister_sender(sender_id);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        continue;
      } else {
        fin_hints.store(0, std::memory_order_relaxed);
      }
    }
    poll_credits();
    // Do not poll send_cq here — request dispatcher waits on signaled WCs.
    auto now = clock::now();
    if (qp_sched &&
        std::chrono::duration_cast<std::chrono::microseconds>(now - last)
                .count() >= static_cast<long>(kSchedIntervalUs)) {
      qp_sched->redistribute();
      uint32_t active = qp_sched->active_qps(sender_id);
      for (size_t qi = 0; qi < qps.size(); ++qi)
        qps[qi]->credit.active.store(qi < active, std::memory_order_release);
      last = now;
    }
    cpu_relax();
  }
}

void ConnHandle::client_bg_loop() {
  using clock = std::chrono::steady_clock;
  auto last = clock::now();
  uint32_t idle = 0;
  while (run_bg.load(std::memory_order_acquire)) {
    // Low-rate blocking drain backup (one thread / conn). Do not busy-compete
    // with resp_disp; only park briefly when the ring was empty.
    if (poll_responses() == 0) {
      if ((++idle & 31) == 0) {
        for (auto& ep : qps) maybe_renew_credits(ep.get());
        std::this_thread::sleep_for(std::chrono::microseconds(50));
      } else {
        cpu_relax();
      }
    } else {
      idle = 0;
    }
    auto now = clock::now();
    if (cfg.enable_sched &&
        std::chrono::duration_cast<std::chrono::microseconds>(now - last)
                .count() >= static_cast<long>(kSchedIntervalUs)) {
      // §5.2 Algorithm 1 when request sizes are skewed.
      std::vector<ThreadStat> stats;
      stats.reserve(16);
      std::vector<uint32_t> active_ids;
      active_ids.reserve(qps.size());
      for (auto& ep : qps) {
        if (ep->credit.active.load(std::memory_order_acquire))
          active_ids.push_back(ep->id);
      }
      if (active_ids.empty()) active_ids.push_back(0);
      {
        uint64_t min_med = UINT64_MAX, max_med = 0;
        for (uint16_t t = 0; t < kMaxThreads; ++t) {
          auto* tls = threads[t].load(std::memory_order_acquire);
          if (!tls || tls->n_reqs == 0) continue;
          ThreadStat s;
          s.tid = t;
          s.median_req_size = tls->compute_median();
          s.n_reqs = tls->n_reqs;
          s.total_bytes = tls->total_bytes;
          min_med = std::min(min_med, s.median_req_size);
          max_med = std::max(max_med, s.median_req_size);
          stats.push_back(s);
        }
        const bool skewed = !stats.empty() && max_med >= min_med * 2 + 128;
        if (skewed) {
          auto tq = map_threads_to_qps(stats, active_ids);
          for (auto& s : stats) {
            auto* tls = threads[s.tid].load(std::memory_order_acquire);
            if (!tls) continue;
            uint32_t tgt = tq[s.tid];
            if (tgt >= qps.size()) tgt = active_ids.front();
            // Sticky: only retarget when the mapped QP actually changes.
            if (tgt != tls->assigned_qp && tgt != tls->target_qp) {
              tls->target_qp = tgt;
              tls->migrate_pending.store(true, std::memory_order_release);
            }
          }
        } else {
          // Uniform (fig6): clear stale migrate so pick_qp stays sticky.
          for (auto& s : stats) {
            auto* tls = threads[s.tid].load(std::memory_order_acquire);
            if (!tls) continue;
            tls->target_qp = tls->assigned_qp;
            tls->migrate_pending.store(false, std::memory_order_release);
          }
        }
        for (auto& s : stats) {
          auto* tls = threads[s.tid].load(std::memory_order_acquire);
          if (!tls) continue;
          tls->n_reqs = 0;
          tls->total_bytes = 0;
          std::memset(tls->size_hist, 0, sizeof(tls->size_hist));
        }
      }
      last = now;
    }
    cpu_relax();
  }
}

// ---------------- Public API ----------------

ConnHandle* fl_listen(const Config& cfg) {
  Config c2 = cfg;
  c2.expect_clients = 1;
  auto* c = new ConnHandle();
  c->cfg = c2;
  c->is_server = true;
  c->node_id = 1;
  c->sender_id = 0;
  FLOCK_CHECK(c->init_device(), "device");
  FLOCK_CHECK(c->create_qps(c2.num_qps), "qps");
  c->listen_fd = tcp_listen(c2.tcp_port);
  FLOCK_LOG("listening on TCP %u (single client)", c2.tcp_port);
  c->conn_fd = tcp_accept(c->listen_fd);
  FLOCK_CHECK(c->exchange_bootstrap(true), "bootstrap");
  c->start_workers();
  return c;
}

ConnHandle* fl_connect(const char* host, const Config& cfg) {
  auto* c = new ConnHandle();
  c->cfg = cfg;
  c->is_server = false;
  c->node_id = 2 + static_cast<uint32_t>(rdtsc() & 0xffff);
  FLOCK_CHECK(c->init_device(), "device");
  FLOCK_CHECK(c->create_qps(cfg.num_qps), "qps");
  c->conn_fd = tcp_connect(host, cfg.tcp_port);
  FLOCK_CHECK(c->exchange_bootstrap(false), "bootstrap");
  c->start_workers();
  FLOCK_LOG("client connected to %s:%u (%u QPs)", host, cfg.tcp_port,
            cfg.num_qps);
  return c;
}

void fl_close(ConnHandle* conn) { delete conn; }

int fl_attach_mreg(ConnHandle* conn, void* addr, size_t len) {
  if (conn->app_mr) ibv_dereg_mr(conn->app_mr);
  conn->app_mr = conn->dev.reg_mr(
      addr, len,
      IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE |
          IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_ATOMIC);
  MrInfo local{reinterpret_cast<uint64_t>(addr), conn->app_mr->rkey,
               static_cast<uint32_t>(len)};
  MrInfo remote{};
  if (conn->is_server) {
    FLOCK_CHECK(io_all(conn->conn_fd, &remote, sizeof(remote), false), "mr");
    FLOCK_CHECK(io_all(conn->conn_fd, &local, sizeof(local), true), "mr");
  } else {
    FLOCK_CHECK(io_all(conn->conn_fd, &local, sizeof(local), true), "mr");
    FLOCK_CHECK(io_all(conn->conn_fd, &remote, sizeof(remote), false), "mr");
  }
  conn->remote_app_mr = remote;
  return 0;
}

int fl_reg_handler(ConnHandle* conn, uint32_t rpc_id, RpcHandler handler) {
  FLOCK_CHECK(rpc_id < kMaxHandlers, "rpc_id");
  conn->handlers[rpc_id] = std::move(handler);
  return 0;
}

int fl_send_rpc(ConnHandle* conn, uint32_t rpc_id, const void* data, size_t len,
                void* resp_buf, size_t resp_cap, size_t* resp_len) {
  uint32_t out = 0;
  int rc = conn->send_rpc(static_cast<uint16_t>(rpc_id), data,
                          static_cast<uint32_t>(len), resp_buf,
                          static_cast<uint32_t>(resp_cap), &out);
  if (resp_len) *resp_len = out;
  return rc;
}

int fl_send_rpc_async(ConnHandle* conn, uint32_t rpc_id, const void* data,
                      size_t len, uint32_t* out_seq) {
  return conn->send_rpc_async(static_cast<uint16_t>(rpc_id), data,
                              static_cast<uint32_t>(len), out_seq);
}

int fl_wait_rpc(ConnHandle* conn, uint32_t seq, void* resp_buf, size_t resp_cap,
                size_t* resp_len) {
  uint32_t out = 0;
  int rc = conn->wait_rpc(seq, resp_buf, static_cast<uint32_t>(resp_cap), &out);
  if (resp_len) *resp_len = out;
  return rc;
}

int fl_recv_res(ConnHandle* conn) { return conn->poll_responses(); }
int fl_recv_rpc(ConnHandle* conn) { return conn->poll_requests(); }

int fl_send_res(ConnHandle* conn, const RpcRequest& req, const void* data,
                size_t len) {
  auto* ep = conn->qps[0].get();
  std::vector<RpcRequest> reqs{req};
  RpcResponse r;
  r.data = const_cast<void*>(data);
  r.len = static_cast<uint32_t>(len);
  r.cap = r.len;
  std::vector<RpcResponse> resps{r};
  conn->send_coalesced_resp(ep, reqs, resps, 0);
  return 0;
}

int fl_register_thread(ConnHandle* conn) {
  conn->register_thread();
  return 0;
}

int fl_bind_qp(ConnHandle* conn, uint32_t qp_index) {
  auto* tls = conn->register_thread();
  if (conn->qps.empty()) return -1;
  uint32_t q = qp_index % static_cast<uint32_t>(conn->qps.size());
  tls->assigned_qp = q;
  tls->target_qp = q;
  tls->migrate_pending.store(false, std::memory_order_release);
  conn->tid_to_qp[tls->tid] = q;
  return 0;
}

static int do_mem(ConnHandle* conn, ibv_wr_opcode op, void* local, uint32_t lkey,
                  uint64_t remote, uint32_t rkey, uint32_t len, uint64_t a = 0,
                  uint64_t b = 0) {
  static std::atomic<uint64_t> mem_seq{1};
  uint64_t tag = kWrIdMemMask | mem_seq.fetch_add(1);

  ibv_sge sge{};
  sge.addr = reinterpret_cast<uint64_t>(local);
  sge.length =
      (op == IBV_WR_RDMA_READ || op == IBV_WR_RDMA_WRITE) ? len : 8;
  sge.lkey = lkey;
  ibv_send_wr wr{};
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.opcode = op;
  wr.send_flags = 0;
  wr.wr_id = tag;
  if (op == IBV_WR_RDMA_READ || op == IBV_WR_RDMA_WRITE) {
    wr.wr.rdma.remote_addr = remote;
    wr.wr.rdma.rkey = rkey;
  } else {
    wr.wr.atomic.remote_addr = remote;
    wr.wr.atomic.rkey = rkey;
    wr.wr.atomic.compare_add = a;
    wr.wr.atomic.swap = b;
  }
  return conn->mem_op(&wr, tag);
}

int fl_read(ConnHandle* conn, void* local, uint64_t remote_addr, size_t len) {
  FLOCK_CHECK(conn->app_mr, "attach_mreg first");
  return do_mem(conn, IBV_WR_RDMA_READ, local, conn->app_mr->lkey, remote_addr,
                conn->remote_app_mr.rkey, static_cast<uint32_t>(len));
}

int fl_write(ConnHandle* conn, const void* local, uint64_t remote_addr,
             size_t len) {
  FLOCK_CHECK(conn->app_mr, "attach_mreg first");
  return do_mem(conn, IBV_WR_RDMA_WRITE, const_cast<void*>(local),
                conn->app_mr->lkey, remote_addr, conn->remote_app_mr.rkey,
                static_cast<uint32_t>(len));
}

int fl_fetch_and_add(ConnHandle* conn, uint64_t* local_result,
                     uint64_t remote_addr, uint64_t add) {
  FLOCK_CHECK(conn->app_mr, "attach_mreg first");
  return do_mem(conn, IBV_WR_ATOMIC_FETCH_AND_ADD, local_result,
                conn->app_mr->lkey, remote_addr, conn->remote_app_mr.rkey, 8,
                add);
}

int fl_cmp_and_swap(ConnHandle* conn, uint64_t* local_result,
                    uint64_t remote_addr, uint64_t compare, uint64_t swap) {
  FLOCK_CHECK(conn->app_mr, "attach_mreg first");
  return do_mem(conn, IBV_WR_ATOMIC_CMP_AND_SWP, local_result,
                conn->app_mr->lkey, remote_addr, conn->remote_app_mr.rkey, 8,
                compare, swap);
}

// ---------------- Multi-client server ----------------

FlockServer::FlockServer(const Config& cfg_)
    : cfg(cfg_), sched(cfg_.max_active_qps) {
  FLOCK_CHECK(dev.open(cfg.dev_name, cfg.ib_port, cfg.gid_index), "device");
  listen_fd = tcp_listen(cfg.tcp_port);
  FLOCK_LOG("FlockServer listening on %u, expect %u clients", cfg.tcp_port,
            cfg.expect_clients);
}

FlockServer::~FlockServer() {
  for (auto& c : clients) {
    if (c) {
      c->stop_workers();
      c->owns_device = false; // device owned by server
    }
  }
  clients.clear();
  if (listen_fd >= 0) ::close(listen_fd);
  dev.close();
}

void FlockServer::reg_handler(uint32_t rpc_id, RpcHandler handler) {
  FLOCK_CHECK(rpc_id < kMaxHandlers, "rpc_id");
  handlers[rpc_id] = std::move(handler);
  for (auto& c : clients)
    if (c) c->handlers[rpc_id] = handlers[rpc_id];
}

void FlockServer::write_ready(const std::string& path) {
  FILE* f = std::fopen(path.c_str(), "w");
  if (f) {
    std::fprintf(f, "ready %zu\n", clients.size());
    std::fclose(f);
  }
}

void FlockServer::accept_all() {
  clients.reserve(cfg.expect_clients);
  for (uint32_t i = 0; i < cfg.expect_clients; ++i) {
    auto c = std::make_unique<ConnHandle>();
    c->cfg = cfg;
    c->is_server = true;
    c->node_id = 1;
    c->sender_id = i;
    c->owns_device = false;
    c->dev.ctx = dev.ctx;
    c->dev.pd = dev.pd;
    c->dev.port_attr = dev.port_attr;
    c->dev.dev_attr = dev.dev_attr;
    c->dev.port = dev.port;
    c->dev.gid_index = dev.gid_index;
    c->dev.lid = dev.lid;
    c->dev.gid = dev.gid;
    c->dev.name = dev.name;
    c->qp_sched = &sched;
    c->handlers = handlers;

    FLOCK_CHECK(c->create_qps(cfg.num_qps), "qps client %u", i);
    FLOCK_LOG("waiting for client %u/%u …", i + 1, cfg.expect_clients);
    c->conn_fd = tcp_accept(listen_fd);
    FLOCK_CHECK(c->exchange_bootstrap(true), "bootstrap %u", i);
    // Start immediately so RPCs arriving right after connect are handled.
    c->start_workers();
    clients.push_back(std::move(c));
    FLOCK_LOG("client %u connected (sender_id=%u)", i, i);
  }
  started_ = true;
}

FlockServer* fl_listen_multi(const Config& cfg) {
  auto* srv = new FlockServer(cfg);
  srv->accept_all();
  return srv;
}

} // namespace flock
