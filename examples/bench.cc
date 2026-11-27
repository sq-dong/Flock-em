// Multi-threaded RPC microbenchmark — exercises Flock sync + coalescing.
#include "flock/flock.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

int main(int argc, char** argv) {
  using namespace flock;

  const char* host = "127.0.0.1";
  Config cfg;
  cfg.tcp_port = 23333;
  cfg.num_qps = 4;
  int n_threads = 8;
  int n_iters = 20000;
  int payload = 64;

  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--host") == 0 && i + 1 < argc)
      host = argv[++i];
    else if (std::strcmp(argv[i], "--dev") == 0 && i + 1 < argc)
      cfg.dev_name = argv[++i];
    else if (std::strcmp(argv[i], "--threads") == 0 && i + 1 < argc)
      n_threads = std::atoi(argv[++i]);
    else if (std::strcmp(argv[i], "--iters") == 0 && i + 1 < argc)
      n_iters = std::atoi(argv[++i]);
    else if (std::strcmp(argv[i], "--payload") == 0 && i + 1 < argc)
      payload = std::atoi(argv[++i]);
    else if (std::strcmp(argv[i], "--qps") == 0 && i + 1 < argc)
      cfg.num_qps = static_cast<uint32_t>(std::atoi(argv[++i]));
  }

  ConnHandle* conn = fl_connect(host, cfg);
  std::atomic<uint64_t> done{0};
  std::atomic<bool> start{false};

  std::vector<std::thread> ths;
  ths.reserve(static_cast<size_t>(n_threads));
  for (int t = 0; t < n_threads; ++t) {
    ths.emplace_back([&, t] {
      fl_register_thread(conn);
      std::vector<char> req(static_cast<size_t>(payload), 'a' + (t % 26));
      std::vector<char> resp(static_cast<size_t>(payload));
      while (!start.load(std::memory_order_acquire))
        ;
      for (int i = 0; i < n_iters; ++i) {
        size_t rlen = 0;
        fl_send_rpc(conn, 0, req.data(), req.size(), resp.data(), resp.size(),
                    &rlen);
        done.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  auto t0 = std::chrono::steady_clock::now();
  start.store(true, std::memory_order_release);
  for (auto& th : ths) th.join();
  auto t1 = std::chrono::steady_clock::now();

  double sec = std::chrono::duration<double>(t1 - t0).count();
  uint64_t ops = done.load();
  std::printf("threads=%d payload=%d ops=%lu thrpt=%.2f Mops/s avg=%.2f us\n",
              n_threads, payload, static_cast<unsigned long>(ops),
              ops / sec / 1e6, sec * 1e6 / ops);

  fl_close(conn);
  return 0;
}
