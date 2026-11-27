// Flock public API — matches SOSP'21 Table 2
#pragma once

#include "common.hpp"
#include "endpoint.hpp"

#include <cstddef>
#include <cstdint>

namespace flock {

class FlockServer; // multi-client server (§5 fan-in)

// ---- Connection setup & MR registration ----

// Single-client listen (expect_clients forced to 1).
ConnHandle* fl_listen(const Config& cfg = Config{});

// Multi-client listen: accepts cfg.expect_clients connections sharing one
// RdmaDevice + QpScheduler. Use this to simulate high fan-in on one machine.
FlockServer* fl_listen_multi(const Config& cfg);

ConnHandle* fl_connect(const char* host, const Config& cfg = Config{});

void fl_close(ConnHandle* conn);

int fl_attach_mreg(ConnHandle* conn, void* addr, size_t len);

// ---- RPC client (sender) ----

int fl_send_rpc(ConnHandle* conn, uint32_t rpc_id, const void* data, size_t len,
                void* resp_buf, size_t resp_cap, size_t* resp_len);

// Outstanding-window API (paper §8.2 outstanding = 1/4/8)
int fl_send_rpc_async(ConnHandle* conn, uint32_t rpc_id, const void* data,
                      size_t len, uint32_t* out_seq);
int fl_wait_rpc(ConnHandle* conn, uint32_t seq, void* resp_buf, size_t resp_cap,
                size_t* resp_len);

int fl_recv_res(ConnHandle* conn);

// ---- RPC server (receiver) ----

int fl_reg_handler(ConnHandle* conn, uint32_t rpc_id, RpcHandler handler);

int fl_recv_rpc(ConnHandle* conn);

int fl_send_res(ConnHandle* conn, const RpcRequest& req, const void* data,
                size_t len);

// ---- Memory & atomics ----

int fl_read(ConnHandle* conn, void* local, uint64_t remote_addr, size_t len);
int fl_write(ConnHandle* conn, const void* local, uint64_t remote_addr,
             size_t len);
int fl_fetch_and_add(ConnHandle* conn, uint64_t* local_result,
                     uint64_t remote_addr, uint64_t add);
int fl_cmp_and_swap(ConnHandle* conn, uint64_t* local_result,
                    uint64_t remote_addr, uint64_t compare, uint64_t swap);

int fl_register_thread(ConnHandle* conn);

// Optionally pin this thread to a QP (overrides scheduler until remapped).
int fl_bind_qp(ConnHandle* conn, uint32_t qp_index);

} // namespace flock

#include "server.hpp"
