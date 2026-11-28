// Paper-style RPC microbench (§8.2–§8.4): multi-process clients, outstanding
// window, latency percentiles. Prints one CSV line per process + aggregate
// on stdout of the parent.
#include "flock/flock.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <new>
#include <numeric>
#include <sys/mman.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

using clk = std::chrono::steady_clock;

// Cross-process gate: stagger connects only, then release all clients into the
// RPC phase together so Σops/max(client_sec) measures concurrent fan-in.
struct StartGate {
  std::atomic<int> ready{0};
  std::atomic<int> go{0};
};

struct LatSample {
  // Store us as uint32 — enough for RPC latencies
  std::vector<uint32_t> us;
  void add(uint64_t v) {
    if (us.size() < 2'000'000) us.push_back(static_cast<uint32_t>(v));
  }
  void merge(const LatSample& o) {
    us.insert(us.end(), o.us.begin(), o.us.end());
  }
  double pct(double p) const {
    if (us.empty()) return 0;
    auto tmp = us;
    size_t k = static_cast<size_t>(p * (tmp.size() - 1));
    std::nth_element(tmp.begin(), tmp.begin() + static_cast<long>(k), tmp.end());
    return tmp[k];
  }
  double mean() const {
    if (us.empty()) return 0;
    return std::accumulate(us.begin(), us.end(), 0.0) / us.size();
  }
};

struct ClientResult {
  uint64_t ops = 0;
  double   sec = 0;
  double   med_us = 0;
  double   p99_us = 0;
  double   mean_us = 0;
};

static ClientResult run_client(const char* host, flock::Config cfg, int threads,
                               int outstanding, int iters, int payload,
                               int large_pct, int large_size, StartGate* gate) {
  using namespace flock;
  ConnHandle* conn = fl_connect(host, cfg);

  std::atomic<bool> start{false};
  std::atomic<uint64_t> done{0};
  std::vector<LatSample> lats(static_cast<size_t>(threads));
  std::vector<std::thread> ths;

  // Paper §8.3.2: ~10% of *threads* issue large requests (not t%100).
  // For 32 threads × 10% → 3 large threads; round-to-nearest.
  const int n_large =
      (large_pct <= 0)
          ? 0
          : std::max(1, (threads * large_pct + 50) / 100);

  for (int t = 0; t < threads; ++t) {
    ths.emplace_back([&, t] {
      fl_register_thread(conn);
      const bool large = t < n_large;
      const int plen = large ? large_size : payload;
      // Size skew handled by §5.2 scheduler (pick_qp live migrate).
      std::vector<char> req(static_cast<size_t>(plen), 'x');
      std::vector<uint32_t> window(static_cast<size_t>(outstanding));
      std::vector<clk::time_point> t_post(static_cast<size_t>(outstanding));
      int inflight = 0;
      int issued = 0;

      while (!start.load(std::memory_order_acquire))
        ;

      while (issued < iters || inflight > 0) {
        while (inflight < outstanding && issued < iters) {
          uint32_t seq = 0;
          auto tp = clk::now();
          fl_send_rpc_async(conn, 0, req.data(), req.size(), &seq);
          window[static_cast<size_t>(inflight)] = seq;
          t_post[static_cast<size_t>(inflight)] = tp;
          ++inflight;
          ++issued;
        }
        // Wait oldest in window (FIFO outstanding)
        if (inflight > 0) {
          size_t rlen = 0;
          fl_wait_rpc(conn, window[0], nullptr, 0, &rlen);
          auto w1 = clk::now();
          uint64_t us = static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::microseconds>(
                  w1 - t_post[0])
                  .count());
          lats[static_cast<size_t>(t)].add(us);
          for (int i = 1; i < inflight; ++i) {
            window[static_cast<size_t>(i - 1)] = window[static_cast<size_t>(i)];
            t_post[static_cast<size_t>(i - 1)] = t_post[static_cast<size_t>(i)];
          }
          --inflight;
          done.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }

  // Wait until every client has connected, then start the timed RPC window
  // together (paper concurrent-fan-in throughput).
  if (gate) {
    gate->ready.fetch_add(1, std::memory_order_acq_rel);
    while (!gate->go.load(std::memory_order_acquire))
      ;
  }
  auto wall0 = clk::now();
  start.store(true, std::memory_order_release);
  for (auto& th : ths) th.join();
  auto wall1 = clk::now();

  ClientResult r;
  r.ops = done.load();
  r.sec = std::chrono::duration<double>(wall1 - wall0).count();
  LatSample all;
  for (auto& s : lats) all.merge(s);
  r.med_us = all.pct(0.50);
  r.p99_us = all.pct(0.99);
  r.mean_us = all.mean();

  // Caller writes the result pipe before we tear down TCP when possible —
  // keep close here for API simplicity; child swaps order below.
  fl_close(conn);
  return r;
}

// Shared memory for child results via pipe
static void write_result(int fd, const ClientResult& r) {
  write(fd, &r, sizeof(r));
}

int main(int argc, char** argv) {
  using namespace flock;
  const char* host = "127.0.0.1";
  Config cfg;
  cfg.tcp_port = 23333;
  cfg.num_qps = 16;
  cfg.max_active_qps = 256;
  cfg.enable_sched = true;
  cfg.max_coalesce = kMaxCoalesce;

  int n_clients = 2;
  int threads = 4;
  int outstanding = 1;
  int iters = 20000;
  int payload = 64;
  int large_pct = 0;
  int large_size = 1024;
  const char* tag = "run";
  // Fig.12 only: sync RPC start after all connects. Other figs keep legacy
  // stagger-and-go (connect then immediately issue RPCs).
  bool rpc_barrier = false;

  for (int i = 1; i < argc; ++i) {
    auto eq = [&](const char* s) { return std::strcmp(argv[i], s) == 0; };
    if (eq("--host") && i + 1 < argc) host = argv[++i];
    else if (eq("--dev") && i + 1 < argc) cfg.dev_name = argv[++i];
    else if (eq("--port") && i + 1 < argc)
      cfg.tcp_port = static_cast<uint16_t>(std::atoi(argv[++i]));
    else if (eq("--clients") && i + 1 < argc) n_clients = std::atoi(argv[++i]);
    else if (eq("--threads") && i + 1 < argc) threads = std::atoi(argv[++i]);
    else if (eq("--outstanding") && i + 1 < argc)
      outstanding = std::atoi(argv[++i]);
    else if (eq("--iters") && i + 1 < argc) iters = std::atoi(argv[++i]);
    else if (eq("--payload") && i + 1 < argc) payload = std::atoi(argv[++i]);
    else if (eq("--qps") && i + 1 < argc)
      cfg.num_qps = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (eq("--max-aqp") && i + 1 < argc)
      cfg.max_active_qps = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (eq("--no-sched")) cfg.enable_sched = false;
    else if (eq("--no-coalesce")) cfg.max_coalesce = 1;
    else if (eq("--farm-lock")) cfg.use_spinlock = true;
    else if (eq("--large-pct") && i + 1 < argc) large_pct = std::atoi(argv[++i]);
    else if (eq("--large-size") && i + 1 < argc)
      large_size = std::atoi(argv[++i]);
    else if (eq("--tag") && i + 1 < argc) tag = argv[++i];
    else if (eq("--rpc-barrier")) rpc_barrier = true;
  }

  FLOCK_CHECK(outstanding >= 1 && outstanding <= (int)kMaxOutstanding,
              "outstanding");

  static constexpr int kMaxClients = 512;
  FLOCK_CHECK(n_clients >= 1 && n_clients <= kMaxClients, "clients");

  StartGate* gate = nullptr;
  if (rpc_barrier) {
    gate = static_cast<StartGate*>(mmap(
        nullptr, sizeof(StartGate), PROT_READ | PROT_WRITE,
        MAP_SHARED | MAP_ANONYMOUS, -1, 0));
    FLOCK_CHECK(gate != MAP_FAILED, "mmap StartGate");
    new (gate) StartGate{};
  }

  std::vector<std::array<int, 2>> pipes(static_cast<size_t>(n_clients));
  std::vector<pid_t> kids;
  kids.reserve(static_cast<size_t>(n_clients));
  // Stagger connects. With --rpc-barrier (fig12), RPC waits until all clients
  // are ready; otherwise each child starts RPCs right after connect (legacy).
  const useconds_t stagger_us =
      (n_clients <= 64) ? 30000u : static_cast<useconds_t>(2'000'000u / n_clients);
  for (int i = 0; i < n_clients; ++i) {
    FLOCK_CHECK(pipe(pipes[static_cast<size_t>(i)].data()) == 0, "pipe");
    pid_t pid = fork();
    FLOCK_CHECK(pid >= 0, "fork");
    if (pid == 0) {
      close(pipes[static_cast<size_t>(i)][0]);
      usleep(static_cast<useconds_t>(i) * stagger_us);
      ClientResult r =
          run_client(host, cfg, threads, outstanding, iters, payload, large_pct,
                     large_size, gate);
      // Publish result before process exit; TCP may already be closed inside
      // run_client — parent collects via pipe independently of peer-close.
      write_result(pipes[static_cast<size_t>(i)][1], r);
      close(pipes[static_cast<size_t>(i)][1]);
      _exit(0);
    }
    close(pipes[static_cast<size_t>(i)][1]);
    kids.push_back(pid);
  }

  // Release the RPC window once every client has connected and armed threads.
  if (gate) {
    const auto t0 = clk::now();
    while (gate->ready.load(std::memory_order_acquire) < n_clients) {
      auto elapsed = std::chrono::duration<double>(clk::now() - t0).count();
      if (elapsed > 2.0 &&
          static_cast<int>(elapsed) % 2 == 0) {
        std::fprintf(stderr, "[bench] connect barrier %d/%d ready\n",
                     gate->ready.load(std::memory_order_relaxed), n_clients);
        std::fflush(stderr);
        // avoid spamming every loop iteration
        usleep(1'000'000);
      } else {
        usleep(1000);
      }
    }
    gate->go.store(1, std::memory_order_release);
    std::fprintf(stderr, "[bench] RPC barrier released (%d clients)\n",
                 n_clients);
    std::fflush(stderr);
  }
  uint64_t total_ops = 0;
  double max_sec = 0;
  int ok_clients = 0;
  LatSample meds, p99s;
  // Collect results as children finish (any order) so one hung client does not
  // hide which peers already completed.
  std::vector<bool> got(static_cast<size_t>(n_clients), false);
  int remaining = n_clients;
  while (remaining > 0) {
    fd_set rfds;
    FD_ZERO(&rfds);
    int maxfd = -1;
    for (int i = 0; i < n_clients; ++i) {
      if (got[static_cast<size_t>(i)]) continue;
      int fd = pipes[static_cast<size_t>(i)][0];
      FD_SET(fd, &rfds);
      if (fd > maxfd) maxfd = fd;
    }
    timeval tv{2, 0};
    int sel = select(maxfd + 1, &rfds, nullptr, nullptr, &tv);
    if (sel == 0) {
      std::fprintf(stderr, "[bench] waiting… %d/%d clients done\n",
                   n_clients - remaining, n_clients);
      std::fflush(stderr);
      continue;
    }
    if (sel < 0) continue;
    for (int i = 0; i < n_clients; ++i) {
      if (got[static_cast<size_t>(i)]) continue;
      int fd = pipes[static_cast<size_t>(i)][0];
      if (!FD_ISSET(fd, &rfds)) continue;
      ClientResult r{};
      ssize_t n = read(fd, &r, sizeof(r));
      close(fd);
      int st = 0;
      waitpid(kids[static_cast<size_t>(i)], &st, 0);
      got[static_cast<size_t>(i)] = true;
      --remaining;
      if (n != (ssize_t)sizeof(r)) {
        std::fprintf(stderr,
                     "[bench] client %d result read failed (n=%zd) status=0x%x "
                     "signaled=%d sig=%d exited=%d code=%d\n",
                     i, n, st, WIFSIGNALED(st),
                     WIFSIGNALED(st) ? WTERMSIG(st) : 0, WIFEXITED(st),
                     WIFEXITED(st) ? WEXITSTATUS(st) : -1);
        std::fflush(stderr);
        // Do not abort the whole fan-in: one dead child used to make the
        // parent exit while siblings still ran (false FAIL in 2s).
        continue;
      }
      std::fprintf(stderr, "[bench] client %d done ops=%llu med=%.1f sec=%.4f\n",
                   i, (unsigned long long)r.ops, r.med_us, r.sec);
      std::fflush(stderr);
      total_ops += r.ops;
      if (r.sec > max_sec) max_sec = r.sec;
      meds.add(static_cast<uint32_t>(r.med_us));
      p99s.add(static_cast<uint32_t>(r.p99_us));
      ++ok_clients;
    }
  }

  if (total_ops == 0 || max_sec <= 0) {
    std::fprintf(stderr, "[bench] no successful clients\n");
    if (gate) munmap(gate, sizeof(StartGate));
    return 1;
  }
  // Aggregate thrpt = Σops / max(client RPC wall). With --rpc-barrier this is
  // concurrent fan-in; without it (legacy figs) stagger can inflate the rate.
  double thrpt_mops = total_ops / max_sec / 1e6;
  std::fprintf(stderr,
               "[bench] ok=%d/%d ops=%llu max_client_sec=%.4f mops=%.4f "
               "rpc_barrier=%d\n",
               ok_clients, n_clients, (unsigned long long)total_ops, max_sec,
               thrpt_mops, rpc_barrier ? 1 : 0);
  std::fflush(stderr);
  // CSV: tag,clients,threads,outstanding,payload,mops,med_us,p99_us
  // For fig11 large-mix, report large_size in the payload column.
  const int csv_payload = (large_pct > 0) ? large_size : payload;
  std::printf("%s,%d,%d,%d,%d,%.4f,%.1f,%.1f\n", tag, n_clients, threads,
              outstanding, csv_payload, thrpt_mops, meds.mean(), p99s.mean());
  std::fflush(stdout);
  if (gate) munmap(gate, sizeof(StartGate));
  return 0;
}
