// Request / response ring buffers with canary completion + published Head (§4.1)
#pragma once

#include "msg.hpp"
#include "rdma.hpp"

#include <atomic>

namespace flock {

// Contiguous registered buffer. Consumer advances head after canary match.
// `published_head` lives in the same MR so the peer can RDMA-read it (§4.1).
class RingBuffer {
public:
  bool init(RdmaDevice& dev, uint32_t bytes);
  void destroy();

  char*       data()       { return buf_; }
  const char* data() const { return buf_; }
  uint32_t    size() const { return size_; }
  ibv_mr*     mr()   const { return mr_; }
  uint32_t    lkey() const { return mr_ ? mr_->lkey : 0; }
  uint32_t    rkey() const { return mr_ ? mr_->rkey : 0; }
  uint64_t    addr() const { return reinterpret_cast<uint64_t>(buf_); }

  // Control word (published head) for peer RDMA Read (§4.1).
  uint32_t* published_head_ptr() {
    return const_cast<uint32_t*>(&published_head_);
  }
  uint64_t published_head_addr() const {
    return reinterpret_cast<uint64_t>(
        const_cast<uint32_t*>(&published_head_));
  }
  ibv_mr*   ctrl_mr() const { return ctrl_mr_; }
  uint32_t  ctrl_rkey() const { return ctrl_mr_ ? ctrl_mr_->rkey : 0; }

  uint32_t alloc(uint32_t need, uint32_t remote_head);
  void advance_tail(uint32_t bytes) { tail_ = (tail_ + bytes) % size_; }
  uint32_t tail() const { return tail_; }
  uint32_t head() const { return head_.load(std::memory_order_acquire); }
  void set_head(uint32_t h) {
    head_.store(h, std::memory_order_release);
    published_head_ = h; // peer may RDMA-read this
  }

  MsgHeader* try_poll();
  void consume(MsgHeader* h);

  MrInfo info() const { return MrInfo{addr(), rkey(), size_}; }
  MrInfo head_info() const {
    return MrInfo{published_head_addr(), ctrl_rkey(), sizeof(uint32_t)};
  }

private:
  char*                 buf_  = nullptr;
  ibv_mr*               mr_   = nullptr;
  ibv_mr*               ctrl_mr_ = nullptr;
  uint32_t              size_ = 0;
  uint32_t              tail_ = 0;
  std::atomic<uint32_t> head_{0};
  // Separate cache-line-ish published head for remote RDMA reads.
  // volatile so CPU stores are visible to the HCA for peer RDMA Reads.
  alignas(64) volatile uint32_t published_head_ = 0;
  bool                  hugepage_ = false;
};

} // namespace flock
