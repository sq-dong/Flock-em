// Echo RPC client — single-threaded correctness check.
#include "flock/flock.h"

#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

int main(int argc, char** argv) {
  using namespace flock;

  const char* host = "127.0.0.1";
  Config cfg;
  cfg.tcp_port = 23333;
  cfg.num_qps = 4;
  int n_iters = 1000;

  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--host") == 0 && i + 1 < argc)
      host = argv[++i];
    else if (std::strcmp(argv[i], "--dev") == 0 && i + 1 < argc)
      cfg.dev_name = argv[++i];
    else if (std::strcmp(argv[i], "--port") == 0 && i + 1 < argc)
      cfg.tcp_port = static_cast<uint16_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--qps") == 0 && i + 1 < argc)
      cfg.num_qps = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--iters") == 0 && i + 1 < argc)
      n_iters = std::atoi(argv[++i]);
  }

  ConnHandle* conn = fl_connect(host, cfg);
  fl_register_thread(conn);

  char req[64];
  char resp[64];
  size_t resp_len = 0;

  auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < n_iters; ++i) {
    std::snprintf(req, sizeof(req), "hello-%d", i);
    const size_t len = std::strlen(req) + 1;
    int rc = fl_send_rpc(conn, /*rpc_id=*/0, req, len, resp, sizeof(resp),
                         &resp_len);
    if (rc != 0 || resp_len != len || std::memcmp(req, resp, len) != 0) {
      std::fprintf(stderr, "mismatch at iter %d\n", i);
      fl_close(conn);
      return 1;
    }
  }
  auto t1 = std::chrono::steady_clock::now();
  double us =
      std::chrono::duration<double, std::micro>(t1 - t0).count() / n_iters;

  // RPC 1: add-one
  uint64_t x = 41, y = 0;
  size_t ylen = 0;
  fl_send_rpc(conn, 1, &x, sizeof(x), &y, sizeof(y), &ylen);
  if (y != 42) {
    std::fprintf(stderr, "add-one failed: got %lu\n",
                 static_cast<unsigned long>(y));
    fl_close(conn);
    return 1;
  }

  std::printf("OK  %d echo RPCs, avg %.2f us/op, add-one=%lu\n", n_iters, us,
              static_cast<unsigned long>(y));
  fl_close(conn);
  return 0;
}
