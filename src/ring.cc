#include "flock/ring.hpp"

#include <sys/mman.h>

namespace flock {

bool RingBuffer::init(RdmaDevice& dev, uint32_t bytes) {
  size_ = bytes;
  buf_ = static_cast<char*>(
      mmap(nullptr, size_, PROT_READ | PROT_WRITE,
           MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB, -1, 0));
  if (buf_ == MAP_FAILED) {
    hugepage_ = false;
    buf_ = static_cast<char*>(std::aligned_alloc(64, size_));
    FLOCK_CHECK(buf_, "alloc ring");
    std::memset(buf_, 0, size_);
  } else {
    hugepage_ = true;
    std::memset(buf_, 0, size_);
  }
  int access = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE |
               IBV_ACCESS_REMOTE_READ;
  mr_ = dev.reg_mr(buf_, size_, access);
  ctrl_mr_ = dev.reg_mr(reinterpret_cast<uint32_t*>(&published_head_),
                        sizeof(uint32_t),
                        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ |
                            IBV_ACCESS_REMOTE_WRITE);
  head_.store(0, std::memory_order_relaxed);
  published_head_.store(0, std::memory_order_relaxed);
  tail_ = 0;
  return true;
}

void RingBuffer::destroy() {
  if (ctrl_mr_) { ibv_dereg_mr(ctrl_mr_); ctrl_mr_ = nullptr; }
  if (mr_) { ibv_dereg_mr(mr_); mr_ = nullptr; }
  if (buf_) {
    if (hugepage_) munmap(buf_, size_);
    else std::free(buf_);
    buf_ = nullptr;
  }
}

uint32_t RingBuffer::alloc(uint32_t need, uint32_t remote_head) {
  auto free_bytes = [&](uint32_t t) -> uint32_t {
    if (remote_head == t) return size_ - 1;
    if (remote_head > t) return remote_head - t - 1;
    return size_ - t + remote_head - 1;
  };
  if (need > size_) return UINT32_MAX;
  uint32_t t = tail_;
  uint32_t contiguous = size_ - t;
  if (need > contiguous) {
    if (free_bytes(t) < contiguous + need) return UINT32_MAX;
    if (contiguous >= sizeof(MsgHeader)) {
      auto* pad = reinterpret_cast<MsgHeader*>(buf_ + t);
      std::memset(pad, 0, sizeof(MsgHeader));
    }
    t = 0;
    tail_ = 0;
  }
  if (free_bytes(t) < need) return UINT32_MAX;
  return t;
}

MsgHeader* RingBuffer::try_poll() {
  uint32_t h = head_.load(std::memory_order_acquire);
  if (h >= size_) {
    set_head(0);
    h = 0;
  }
  if (h + sizeof(MsgHeader) > size_) {
    set_head(0);
    h = 0;
  }
  auto* hdr = reinterpret_cast<MsgHeader*>(buf_ + h);

  // Explicit end-of-ring wrap pad from sender (§4.1) — jump once, no recurse.
  if (hdr->flags & kFlagWrapPad) {
    set_head(0);
    if (h == 0) return nullptr; // avoid spinning on a pad at offset 0
    h = 0;
    hdr = reinterpret_cast<MsgHeader*>(buf_);
  }

  // Legacy/small-gap pad: zero header near end of ring → wrap
  if (!(hdr->flags & kFlagWrapPad) && hdr->canary == 0 && hdr->total_len == 0) {
    if (h != 0 && (h + sizeof(MsgHeader) >= size_ ||
                   (size_ - h) < sizeof(MsgHeader) + sizeof(uint64_t))) {
      set_head(0);
      h = 0;
      hdr = reinterpret_cast<MsgHeader*>(buf_);
    } else {
      return nullptr; // mid-ring zeros: no message yet
    }
  }
  if (hdr->flags & kFlagWrapPad) return nullptr;
  if (hdr->canary == 0) return nullptr;
  if (hdr->total_len < sizeof(MsgHeader) + sizeof(uint64_t)) return nullptr;
  if (h + hdr->total_len > size_) return nullptr;

  uint64_t trail =
      *reinterpret_cast<uint64_t*>(buf_ + h + hdr->total_len - sizeof(uint64_t));
  if (trail != hdr->canary) return nullptr;
  return hdr;
}

void RingBuffer::consume(MsgHeader* h) {
  uint32_t off = static_cast<uint32_t>(reinterpret_cast<char*>(h) - buf_);
  const uint32_t len = h->total_len;
  uint32_t next = (off + len) % size_;
  // Clear control fields so a recycled slot cannot be mistaken for a live msg.
  *reinterpret_cast<uint64_t*>(buf_ + off + len - sizeof(uint64_t)) = 0;
  h->canary = 0;
  h->flags = 0;
  h->total_len = 0;
  h->num_msgs = 0;
  set_head(next);
}

} // namespace flock
