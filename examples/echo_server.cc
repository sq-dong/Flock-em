// Multi-client echo server — register handlers BEFORE accept.
#include "flock/flock.h"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <thread>

static std::atomic<bool> g_run{true};
static void on_sig(int) { g_run.store(false); }

int main(int argc, char** argv) {
  using namespace flock;
  std::signal(SIGINT, on_sig);

  Config cfg;
  cfg.tcp_port = 23333;
  cfg.num_qps = 16;
  cfg.expect_clients = 4;
  cfg.num_rpc_workers = 0; // inline handlers (simpler / lower latency)
  cfg.max_active_qps = 256;
  // 0 = full echo. Paper §8.3.2 fig11: large requests get 64B responses.
  uint32_t resp_cap = 0;
  // Prefer a shared NFS path so remote paper_bench children can wait on it.
  const char* ready_file = "/home/dongshuqi/Flock/repro/results/server.ready";

  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--dev") == 0 && i + 1 < argc)
      cfg.dev_name = argv[++i];
    else if (std::strcmp(argv[i], "--port") == 0 && i + 1 < argc)
      cfg.tcp_port = static_cast<uint16_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--qps") == 0 && i + 1 < argc)
      cfg.num_qps = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--clients") == 0 && i + 1 < argc)
      cfg.expect_clients = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--workers") == 0 && i + 1 < argc)
      cfg.num_rpc_workers = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--resp-cap") == 0 && i + 1 < argc)
      resp_cap = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--ready-file") == 0 && i + 1 < argc)
      ready_file = argv[++i];
  }

  FlockServer srv(cfg);
  srv.reg_handler(0, [resp_cap](const RpcRequest& req, RpcResponse& resp) {
    uint32_t n = std::min(req.len, resp.cap);
    if (resp_cap > 0) n = std::min(n, resp_cap);
    resp.len = n;
    std::memcpy(resp.data, req.data, resp.len);
  });
  srv.reg_handler(1, [](const RpcRequest& req, RpcResponse& resp) {
    uint64_t v = 0;
    if (req.len >= sizeof(v)) std::memcpy(&v, req.data, sizeof(v));
    v += 1;
    resp.len = sizeof(v);
    std::memcpy(resp.data, &v, sizeof(v));
  });

  std::printf("[echo_server] listening, expect %u clients…\n",
              cfg.expect_clients);
  std::fflush(stdout);
  srv.accept_all();
  srv.write_ready(ready_file);
  std::printf("[echo_server] ready (%u clients). Ctrl-C to exit.\n",
              cfg.expect_clients);
  std::fflush(stdout);

  while (g_run.load())
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  return 0;
}
