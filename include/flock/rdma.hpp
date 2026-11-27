// Thin RDMA helpers: device, PD, CQ, RC QP, verbs
#pragma once

#include "common.hpp"

#include <infiniband/verbs.h>

#include <string>

namespace flock {

struct RdmaDevice {
  ibv_context*   ctx  = nullptr;
  ibv_pd*        pd   = nullptr;
  ibv_port_attr  port_attr{};
  ibv_device_attr dev_attr{};
  uint8_t        port = 1;
  int            gid_index = -1;
  uint16_t       lid  = 0;
  union ibv_gid  gid{};
  std::string    name;

  bool open(const char* prefer = nullptr, int ib_port = 1, int gid_idx = -1);
  void close();
  ibv_mr* reg_mr(void* addr, size_t len, int access) const;
  ibv_cq* create_cq(int depth) const;
};

// Packed for TCP bootstrap — must match on both peers.
#pragma pack(push, 1)
struct QpInfo {
  uint32_t qpn = 0;
  uint16_t lid = 0;
  uint32_t psn = 0;
  uint8_t  gid[16]{};
};

struct MrInfo {
  uint64_t addr = 0;
  uint32_t rkey = 0;
  uint32_t size = 0;
};

struct BootstrapQp {
  QpInfo qp;
  MrInfo req_ring;
  MrInfo resp_ring;
  MrInfo credit_buf;
  MrInfo req_head;
  MrInfo resp_head;
};

struct BootstrapHdr {
  uint32_t magic;
  uint32_t num_qps;
  uint32_t ring_bytes;
  uint32_t init_credits;
  uint32_t node_id;
};
#pragma pack(pop)

constexpr uint32_t kBootstrapMagic = 0x464c434bu; // 'FLCK'
constexpr uint32_t kRcPsn          = 0;           // SepHash-style fixed PSN

ibv_qp* create_rc_qp(ibv_pd* pd, ibv_cq* send_cq, ibv_cq* recv_cq,
                     uint32_t depth = kQPDepth);

bool qp_to_init(ibv_qp* qp, const RdmaDevice& dev);
bool qp_to_rtr(ibv_qp* qp, const RdmaDevice& dev, const QpInfo& remote);
bool qp_to_rts(ibv_qp* qp, uint32_t psn = kRcPsn);

int  poll_cq(ibv_cq* cq, int max_wc, ibv_wc* wc);

bool post_write(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
                uint32_t rkey, uint32_t len, bool signal, uint64_t wr_id);

bool post_write_imm(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
                    uint32_t rkey, uint32_t len, uint32_t imm, bool signal,
                    uint64_t wr_id);

bool post_read(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
               uint32_t rkey, uint32_t len, bool signal, uint64_t wr_id);

bool post_faa(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
              uint32_t rkey, uint64_t add, bool signal, uint64_t wr_id);

bool post_cas(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint64_t raddr,
              uint32_t rkey, uint64_t cmp, uint64_t swap, bool signal,
              uint64_t wr_id);

bool post_recv(ibv_qp* qp, uint64_t laddr, uint32_t lkey, uint32_t len,
               uint64_t wr_id);

bool post_wr_chain(ibv_qp* qp, ibv_send_wr* first);

} // namespace flock
