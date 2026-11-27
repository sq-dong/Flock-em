// Multi-client Flock server — shares device + QP scheduler (§5 high fan-in)
#pragma once

#include "endpoint.hpp"

#include <memory>
#include <string>
#include <vector>

namespace flock {

class FlockServer {
public:
  explicit FlockServer(const Config& cfg);
  ~FlockServer();

  void reg_handler(uint32_t rpc_id, RpcHandler handler);

  // Accept expect_clients connections; start workers immediately after each
  // bootstrap so early RPCs are not lost. Copies current handlers to each conn.
  void accept_all();

  // Optional: touch a ready file after all clients are up (for experiment scripts).
  void write_ready(const std::string& path);

  std::array<RpcHandler, kMaxHandlers> handlers{};
  Config cfg;
  RdmaDevice dev;
  QpScheduler sched;
  int listen_fd = -1;
  std::vector<std::unique_ptr<ConnHandle>> clients;
  bool started_ = false;
};

// Convenience: listen + accept (handlers empty → default echo in poll_requests).
FlockServer* fl_listen_multi(const Config& cfg);

} // namespace flock
