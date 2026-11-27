// Single-machine fan-in simulator: fork N client processes (paper §8.4 style).
// Usage:
//   ./flock_echo_server --clients 8 --dev mlx5_2
//   ./flock_sim_fanin --clients 8 --dev mlx5_2 --host 127.0.0.1 --threads 4
#include "flock/flock.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

static int run_one_client(const char* host, flock::Config cfg, int threads,
                          int iters, int payload) {
  using namespace flock;
  ConnHandle* conn = fl_connect(host, cfg);
  std::atomic<uint64_t> done{0};
  std::atomic<bool> start{false};
  std::vector<std::thread> ths;
  for (int t = 0; t < threads; ++t) {
    ths.emplace_back([&, t] {
      fl_register_thread(conn);
      std::vector<char> req(static_cast<size_t>(payload), 'a' + (t % 26));
      std::vector<char> resp(static_cast<size_t>(payload));
      while (!start.load(std::memory_order_acquire))
        ;
      for (int i = 0; i < iters; ++i) {
        size_t rlen = 0;
        fl_send_rpc(conn, 0, req.data(), req.size(), resp.data(), resp.size(),
                    &rlen);
        done.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  auto t0 = std::chrono::steady_clock::now();
  start.store(true);
  for (auto& th : ths) th.join();
  auto t1 = std::chrono::steady_clock::now();
  double sec = std::chrono::duration<double>(t1 - t0).count();
  uint64_t ops = done.load();
  std::printf("[pid %d] ops=%lu thrpt=%.2f Mops/s\n", getpid(),
              static_cast<unsigned long>(ops), ops / sec / 1e6);
  fl_close(conn);
  return 0;
}

int main(int argc, char** argv) {
  using namespace flock;
  const char* host = "127.0.0.1";
  Config cfg;
  cfg.tcp_port = 23333;
  cfg.num_qps = 4;
  int n_clients = 4;
  int threads = 4;
  int iters = 5000;
  int payload = 64;

  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--host") == 0 && i + 1 < argc)
      host = argv[++i];
    else if (std::strcmp(argv[i], "--dev") == 0 && i + 1 < argc)
      cfg.dev_name = argv[++i];
    else if (std::strcmp(argv[i], "--port") == 0 && i + 1 < argc)
      cfg.tcp_port = static_cast<uint16_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--clients") == 0 && i + 1 < argc)
      n_clients = std::atoi(argv[++i]);
    else if (std::strcmp(argv[i], "--threads") == 0 && i + 1 < argc)
      threads = std::atoi(argv[++i]);
    else if (std::strcmp(argv[i], "--iters") == 0 && i + 1 < argc)
      iters = std::atoi(argv[++i]);
    else if (std::strcmp(argv[i], "--payload") == 0 && i + 1 < argc)
      payload = std::atoi(argv[++i]);
    else if (std::strcmp(argv[i], "--qps") == 0 && i + 1 < argc)
      cfg.num_qps = static_cast<uint32_t>(std::atoi(argv[++i]));
  }

  std::printf("sim_fanin: forking %d client processes × %d threads\n",
              n_clients, threads);

  std::vector<pid_t> kids;
  for (int i = 0; i < n_clients; ++i) {
    pid_t pid = fork();
    FLOCK_CHECK(pid >= 0, "fork");
    if (pid == 0) {
      // Stagger connect slightly
      usleep(static_cast<useconds_t>(i * 20000));
      _exit(run_one_client(host, cfg, threads, iters, payload));
    }
    kids.push_back(pid);
  }

  int fail = 0;
  for (pid_t p : kids) {
    int st = 0;
    waitpid(p, &st, 0);
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) ++fail;
  }
  std::printf("sim_fanin done, failures=%d\n", fail);
  return fail ? 1 : 0;
}
