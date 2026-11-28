#include "flock/rdma.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <unistd.h>

namespace flock {

bool RdmaDevice::open(const char* prefer, int ib_port, int gid_idx) {
  int n = 0;
  ibv_device** list = ibv_get_device_list(&n);
  FLOCK_CHECK(list && n > 0, "no RDMA devices");

  ibv_device* chosen = nullptr;
  for (int i = 0; i < n; ++i) {
    if (prefer && std::strcmp(list[i]->name, prefer) == 0) {
      chosen = list[i];
      break;
    }
  }
  if (!chosen) {
    for (int i = 0; i < n; ++i) {
      ibv_context* tmp = ibv_open_device(list[i]);
      if (!tmp) continue;
      ibv_port_attr pa{};
      if (ibv_query_port(tmp, ib_port, &pa) == 0 &&
          pa.state == IBV_PORT_ACTIVE) {
        chosen = list[i];
        ibv_close_device(tmp);
        break;
      }
      ibv_close_device(tmp);
    }
  }
  if (!chosen) chosen = list[0];

  name = chosen->name;
  ctx  = ibv_open_device(chosen);
  ibv_free_device_list(list);
  FLOCK_CHECK(ctx, "ibv_open_device(%s)", name.c_str());

  FLOCK_CHECK(ibv_query_device(ctx, &dev_attr) == 0, "query_device");
  port = static_cast<uint8_t>(ib_port);
  FLOCK_CHECK(ibv_query_port(ctx, port, &port_attr) == 0, "query_port");
  lid  = port_attr.lid;

  gid_index = gid_idx;
  if (gid_index < 0 && port_attr.link_layer == IBV_LINK_LAYER_ETHERNET)
    gid_index = 0;
  if (gid_index >= 0)
    FLOCK_CHECK(ibv_query_gid(ctx, port, gid_index, &gid) == 0, "query_gid");

  pd = ibv_alloc_pd(ctx);
  FLOCK_CHECK(pd, "alloc_pd");
  FLOCK_LOG("opened device %s port %d lid %u mtu_enum=%d link %s", name.c_str(),
            port, lid, (int)port_attr.active_mtu,
            port_attr.link_layer == IBV_LINK_LAYER_ETHERNET ? "RoCE" : "IB");
  return true;
}

void RdmaDevice::close() {
  if (pd)  { ibv_dealloc_pd(pd); pd = nullptr; }
  if (ctx) { ibv_close_device(ctx); ctx = nullptr; }
}

ibv_mr* RdmaDevice::reg_mr(void* addr, size_t len, int access) const {
  ibv_mr* mr = ibv_reg_mr(pd, addr, len, access);
  FLOCK_CHECK(mr, "ibv_reg_mr len=%zu", len);
  return mr;
}

ibv_cq* RdmaDevice::create_cq(int depth) const {
  ibv_cq* cq = ibv_create_cq(ctx, depth, nullptr, nullptr, 0);
  FLOCK_CHECK(cq, "create_cq");
  return cq;
}

ibv_qp* create_rc_qp(ibv_pd* pd, ibv_cq* send_cq, ibv_cq* recv_cq,
                     uint32_t depth) {
  ibv_qp_init_attr attr{};
  attr.send_cq = send_cq;
  attr.recv_cq = recv_cq;
  attr.qp_type = IBV_QPT_RC;
  attr.cap.max_send_wr  = depth;
  attr.cap.max_recv_wr  = depth;
  attr.cap.max_send_sge = 1;
  attr.cap.max_recv_sge = 1;
  // Prefer paper-style inline for small RDMA Writes; fall back if the HCA
  // rejects the requested WQE inline budget.
  uint32_t inline_budget = kMaxInlineData;
  ibv_qp* qp = nullptr;
  while (!qp) {
    attr.cap.max_inline_data = inline_budget;
    qp = ibv_create_qp(pd, &attr);
    if (qp) break;
    if (inline_budget == 0) break;
    inline_budget = (inline_budget > 64) ? inline_budget / 2 : 0;
  }
  FLOCK_CHECK(qp, "create_qp");
  return qp;
}

bool qp_to_init(ibv_qp* qp, const RdmaDevice& dev) {
  ibv_qp_attr attr{};
  attr.qp_state        = IBV_QPS_INIT;
  attr.pkey_index      = 0;
  attr.port_num        = dev.port;
  attr.qp_access_flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE |
                         IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_ATOMIC;
  int flags = IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS;
  int r = ibv_modify_qp(qp, &attr, flags);
  FLOCK_CHECK(r == 0, "QP→INIT errno=%d", errno);
  return true;
}

bool qp_to_rtr(ibv_qp* qp, const RdmaDevice& dev, const QpInfo& remote) {
  ibv_qp_attr attr{};
  attr.qp_state           = IBV_QPS_RTR;
  // Match working cluster tools (ib_write_bw / SMART): 4096
  attr.path_mtu           = IBV_MTU_4096;
  attr.dest_qp_num        = remote.qpn;
  attr.rq_psn             = remote.psn; // peer's starting SQ PSN
  attr.max_dest_rd_atomic = 16;
  attr.min_rnr_timer      = 12;

  attr.ah_attr.dlid          = remote.lid;
  attr.ah_attr.sl            = 0;
  attr.ah_attr.src_path_bits = 0;
  attr.ah_attr.port_num      = dev.port;
  attr.ah_attr.is_global     = 0;

  if (dev.port_attr.link_layer == IBV_LINK_LAYER_ETHERNET ||
      dev.gid_index >= 0) {
    attr.ah_attr.is_global = 1;
    attr.ah_attr.grh.hop_limit = 1;
    attr.ah_attr.grh.sgid_index =
        static_cast<uint8_t>(dev.gid_index >= 0 ? dev.gid_index : 0);
    std::memcpy(&attr.ah_attr.grh.dgid, remote.gid, 16);
  }

  int flags = IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN |
              IBV_QP_RQ_PSN | IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER;
  int r = ibv_modify_qp(qp, &attr, flags);
  FLOCK_CHECK(r == 0, "QP→RTR errno=%d dest_qpn=%u dlid=%u", errno, remote.qpn,
              remote.lid);
  return true;
}

bool qp_to_rts(ibv_qp* qp, uint32_t psn) {
  ibv_qp_attr attr{};
  attr.qp_state      = IBV_QPS_RTS;
  attr.timeout       = 14;
  attr.retry_cnt     = 7;
  // 6 = finite retries. 7 = infinite and can hang forever on RQ underrun.
  attr.rnr_retry     = 6;
  attr.sq_psn        = psn;
  attr.max_rd_atomic = 16;
  int flags = IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
              IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC;
  int r = ibv_modify_qp(qp, &attr, flags);
  FLOCK_CHECK(r == 0, "QP→RTS errno=%d", errno);
  return true;
}

int poll_cq(ibv_cq* cq, int max_wc, ibv_wc* wc) {
  return ibv_poll_cq(cq, max_wc, wc);
}

static bool post_send(ibv_qp* qp, ibv_send_wr* wr) {
  ibv_send_wr* bad = nullptr;
  int r = ibv_post_send(qp, wr, &bad);
  if (r) {
    FLOCK_LOG("ibv_post_send failed: %d", r);
    return false;
  }
  return true;
}

bool post_write(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
                uint32_t rkey, uint32_t len, bool signal, uint64_t wr_id) {
  ibv_sge sge{};
  sge.addr   = laddr;
  sge.length = len;
  sge.lkey   = lkey;
  ibv_send_wr wr{};
  wr.wr_id = wr_id;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.opcode  = IBV_WR_RDMA_WRITE;
  wr.send_flags = signal ? IBV_SEND_SIGNALED : 0;
  // §7: inline small Writes (64B RPC msgs fit; large/coalesced skip).
  if (len <= kMaxInlineData) wr.send_flags |= IBV_SEND_INLINE;
  wr.wr.rdma.remote_addr = raddr;
  wr.wr.rdma.rkey        = rkey;
  return post_send(qp, &wr);
}

bool post_write_imm(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
                    uint32_t rkey, uint32_t len, uint32_t imm, bool signal,
                    uint64_t wr_id) {
  ibv_sge sge{};
  sge.addr   = laddr;
  sge.length = len;
  sge.lkey   = lkey;
  ibv_send_wr wr{};
  wr.wr_id = wr_id;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.opcode  = IBV_WR_RDMA_WRITE_WITH_IMM;
  wr.send_flags = signal ? IBV_SEND_SIGNALED : 0;
  if (len <= kMaxInlineData) wr.send_flags |= IBV_SEND_INLINE;
  wr.imm_data = imm;
  wr.wr.rdma.remote_addr = raddr;
  wr.wr.rdma.rkey        = rkey;
  return post_send(qp, &wr);
}

bool post_read(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
               uint32_t rkey, uint32_t len, bool signal, uint64_t wr_id) {
  ibv_sge sge{};
  sge.addr = laddr; sge.length = len; sge.lkey = lkey;
  ibv_send_wr wr{};
  wr.wr_id = wr_id; wr.sg_list = &sge; wr.num_sge = 1;
  wr.opcode = IBV_WR_RDMA_READ;
  wr.send_flags = signal ? IBV_SEND_SIGNALED : 0;
  wr.wr.rdma.remote_addr = raddr;
  wr.wr.rdma.rkey = rkey;
  return post_send(qp, &wr);
}

bool post_faa(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
              uint32_t rkey, uint64_t add, bool signal, uint64_t wr_id) {
  ibv_sge sge{};
  sge.addr = laddr; sge.length = sizeof(uint64_t); sge.lkey = lkey;
  ibv_send_wr wr{};
  wr.wr_id = wr_id; wr.sg_list = &sge; wr.num_sge = 1;
  wr.opcode = IBV_WR_ATOMIC_FETCH_AND_ADD;
  wr.send_flags = signal ? IBV_SEND_SIGNALED : 0;
  wr.wr.atomic.remote_addr = raddr;
  wr.wr.atomic.rkey = rkey;
  wr.wr.atomic.compare_add = add;
  return post_send(qp, &wr);
}

bool post_cas(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
              uint32_t rkey, uint64_t cmp, uint64_t swap, bool signal,
              uint64_t wr_id) {
  ibv_sge sge{};
  sge.addr = laddr; sge.length = sizeof(uint64_t); sge.lkey = lkey;
  ibv_send_wr wr{};
  wr.wr_id = wr_id; wr.sg_list = &sge; wr.num_sge = 1;
  wr.opcode = IBV_WR_ATOMIC_CMP_AND_SWP;
  wr.send_flags = signal ? IBV_SEND_SIGNALED : 0;
  wr.wr.atomic.remote_addr = raddr;
  wr.wr.atomic.rkey = rkey;
  wr.wr.atomic.compare_add = cmp;
  wr.wr.atomic.swap = swap;
  return post_send(qp, &wr);
}

bool post_recv(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint32_t len,
               uint64_t wr_id) {
  ibv_sge sge{};
  sge.addr = laddr; sge.length = len; sge.lkey = lkey;
  ibv_recv_wr wr{};
  wr.wr_id = wr_id; wr.sg_list = &sge; wr.num_sge = 1;
  ibv_recv_wr* bad = nullptr;
  return ibv_post_recv(qp, &wr, &bad) == 0;
}

bool post_wr_chain(ibv_qp* qp, ibv_send_wr* first) {
  return post_send(qp, first);
}

} // namespace flock
