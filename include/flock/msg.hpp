// Wire format for coalesced RPC request / response (§4.1)
#pragma once

#include "common.hpp"

#include <cstddef>

namespace flock {

// Message = Header | (Meta + Data)* | Canary
// RDMA writes are left-to-right; receiver polls Header then Canary.

#pragma pack(push, 1)
struct MsgHeader {
  uint32_t total_len;     // bytes from header start through trailing canary
  uint16_t num_msgs;      // coalesced request / response count
  uint16_t flags;         // bit flags
  uint64_t canary;        // must match trailing canary
  uint32_t head_piggy;    // receiver Head (free-space feedback)
  uint32_t credits;       // credits granted (piggybacked on response)
  uint32_t reserved;
};

enum MsgFlags : uint16_t {
  kFlagNone       = 0,
  kFlagCreditAck  = 1 << 0, // response carries credit grant
  kFlagInactiveQP = 1 << 1, // QP deactivated by scheduler
  kFlagWrapPad    = 1 << 15, // end-of-ring pad — receiver jumps Head to 0
};

struct MsgMeta {
  uint32_t data_len;
  uint16_t thread_id;
  uint16_t rpc_id;
  uint32_t seq_id;
};
#pragma pack(pop)

static_assert(sizeof(MsgHeader) == 28, "MsgHeader size");
static_assert(sizeof(MsgMeta) == 12, "MsgMeta size");

inline size_t msg_bytes(uint16_t n, const uint32_t* lens) {
  size_t s = sizeof(MsgHeader);
  for (uint16_t i = 0; i < n; ++i)
    s += sizeof(MsgMeta) + lens[i];
  return s + sizeof(uint64_t); // trailing canary
}

inline size_t msg_bytes_one(uint32_t len) {
  return sizeof(MsgHeader) + sizeof(MsgMeta) + len + sizeof(uint64_t);
}

// Credit-renew payload written with imm (§7)
#pragma pack(push, 1)
struct CreditRequest {
  uint32_t qp_local_id;       // index within connection
  uint32_t coalescing_median; // median coalesce degree since last renew
  uint32_t credits_wanted;    // typically C
};
#pragma pack(pop)

} // namespace flock
