#ifndef SHM_RINGBUF_IPC_RING_BUFFER_HPP_
#define SHM_RINGBUF_IPC_RING_BUFFER_HPP_

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <stdexcept>

namespace shm_ipc {

inline constexpr std::uint64_t kShmMagic = 0x53484D5242554631ULL; // "SHMRBUF1"
inline constexpr std::uint32_t kProtocolVersion = 1;
inline constexpr std::size_t kCacheLineBytes = 64;
inline constexpr std::size_t kHeaderBytes = 256;
inline constexpr std::uint16_t kFlagWrapSkip = 0x0001;

/// Standard IEEE 802.3 CRC-32 checksum computed identically in C++20 and Rust.
[[nodiscard]] inline std::uint32_t crc32_ieee(std::span<const std::uint8_t> data) noexcept {
    std::uint32_t crc = 0xFFFFFFFFU;
    for (const std::uint8_t byte : data) {
        crc ^= static_cast<std::uint32_t>(byte);
        for (int bit = 0; bit < 8; ++bit) {
            const std::uint32_t mask = -(crc & 1U);
            crc = (crc >> 1) ^ (0xEDB88320U & mask);
        }
    }
    return ~crc;
}

/// 16-byte 8-byte-aligned TLV frame header stored inline inside the data ring.
struct alignas(8) FrameHeader {
    std::uint16_t msg_type;
    std::uint16_t flags;
    std::uint32_t payload_len;
    std::uint32_t crc32;
    std::uint32_t seq_no;
};
static_assert(sizeof(FrameHeader) == 16, "TLV FrameHeader must be 16 bytes");

/// 256-byte shared-memory control block isolating producer and consumer hot atomics
/// onto separate 64-byte cache lines to eliminate false sharing across CPU cores.
struct alignas(kCacheLineBytes) ShmControlBlock {
    // Cache Line 0 (0..64): Immutable ring configuration & lifecycle state
    std::uint64_t magic;
    std::uint32_t version;
    std::uint32_t reserved0;
    std::uint64_t capacity_bytes;
    std::uint64_t capacity_mask;
    std::atomic<std::uint32_t> closed;
    std::uint8_t pad_line0[64 - 36];

    // Cache Line 1 (64..128): Producer-owned write cursor
    alignas(kCacheLineBytes) std::atomic<std::uint64_t> write_pos;
    std::uint8_t pad_line1[64 - sizeof(std::atomic<std::uint64_t>)];

    // Cache Line 2 (128..192): Consumer-owned read cursor
    alignas(kCacheLineBytes) std::atomic<std::uint64_t> read_pos;
    std::uint8_t pad_line2[64 - sizeof(std::atomic<std::uint64_t>)];

    // Cache Line 3 (192..256): Shared operational telemetry
    alignas(kCacheLineBytes) std::atomic<std::uint64_t> frames_sent;
    std::atomic<std::uint64_t> frames_received;
    std::atomic<std::uint64_t> crc_failures;
    std::uint8_t pad_line3[64 - 3 * sizeof(std::atomic<std::uint64_t>)];
};
static_assert(sizeof(ShmControlBlock) == kHeaderBytes, "Control block must equal 256 bytes");
static_assert(std::atomic<std::uint64_t>::is_always_lock_free, "64-bit atomics must be lock-free");

[[nodiscard]] constexpr std::size_t align_up_8(std::size_t n) noexcept {
    return (n + 7U) & ~static_cast<std::size_t>(7U);
}

struct ZeroCopyFrameView {
    std::uint16_t msg_type;
    std::uint32_t seq_no;
    std::span<const std::uint8_t> payload;
};

enum class ReadResultTag {
    empty,
    ok,
    closed,
    crc_mismatch
};

struct ReadOutcome {
    ReadResultTag tag{ReadResultTag::empty};
    ZeroCopyFrameView frame{};
};

/// Wait-free Single-Producer Single-Consumer (SPSC) zero-copy TLV ring producer
/// with cached consumer cursor to minimize cross-core MESI cache invalidations.
class SpscProducer {
public:
    static SpscProducer initialize(std::span<std::uint8_t> region) {
        if (region.size() <= kHeaderBytes + 64) {
            throw std::invalid_argument("shared region too small for control block + ring");
        }
        const std::size_t ring_cap = region.size() - kHeaderBytes;
        if (!std::has_single_bit(ring_cap)) {
            throw std::invalid_argument("ring data capacity (region_size - 256) must be a power of 2");
        }

        std::memset(region.data(), 0, kHeaderBytes);
        auto* ctrl = reinterpret_cast<ShmControlBlock*>(region.data());
        ctrl->version = kProtocolVersion;
        ctrl->capacity_bytes = ring_cap;
        ctrl->capacity_mask = ring_cap - 1;
        ctrl->closed.store(0, std::memory_order_relaxed);
        ctrl->write_pos.store(0, std::memory_order_relaxed);
        ctrl->read_pos.store(0, std::memory_order_relaxed);
        ctrl->frames_sent.store(0, std::memory_order_relaxed);
        ctrl->frames_received.store(0, std::memory_order_relaxed);
        ctrl->crc_failures.store(0, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);
        ctrl->magic = kShmMagic;

        return SpscProducer(ctrl, region.data() + kHeaderBytes, ring_cap);
    }

    /// Attempts to publish a contiguous TLV frame without syscalls or heap allocation.
    /// Returns `false` on backpressure (insufficient free ring space).
    [[nodiscard]] bool try_publish(std::uint16_t msg_type, std::span<const std::uint8_t> payload) noexcept {
        const std::size_t aligned_payload = align_up_8(payload.size());
        const std::size_t frame_bytes = sizeof(FrameHeader) + aligned_payload;
        if (frame_bytes + sizeof(FrameHeader) > capacity_) {
            return false;
        }

        const std::uint64_t w = ctrl_->write_pos.load(std::memory_order_relaxed);
        const std::size_t offset = static_cast<std::size_t>(w & mask_);
        const std::size_t tail_rem = capacity_ - offset;

        const bool needs_wrap_pad = (tail_rem < frame_bytes);
        const std::size_t total_needed = needs_wrap_pad ? (tail_rem + frame_bytes) : frame_bytes;

        if ((capacity_ - static_cast<std::size_t>(w - cached_read_pos_)) < total_needed) {
            cached_read_pos_ = ctrl_->read_pos.load(std::memory_order_acquire);
            if ((capacity_ - static_cast<std::size_t>(w - cached_read_pos_)) < total_needed) {
                return false; // Ring full (backpressure)
            }
        }

        std::uint64_t cursor = w;
        std::size_t write_offset = offset;

        if (needs_wrap_pad) {
            // Emit skip marker in remaining tail so the real frame sits contiguously at offset 0.
            FrameHeader pad_hdr{};
            pad_hdr.msg_type = 0;
            pad_hdr.flags = kFlagWrapSkip;
            pad_hdr.payload_len = static_cast<std::uint32_t>(tail_rem - sizeof(FrameHeader));
            pad_hdr.crc32 = 0;
            pad_hdr.seq_no = 0;
            std::memcpy(ring_ + write_offset, &pad_hdr, sizeof(FrameHeader));
            cursor += tail_rem;
            write_offset = 0;
        }

        const std::uint32_t seq = ++next_seq_;
        FrameHeader hdr{};
        hdr.msg_type = msg_type;
        hdr.flags = 0;
        hdr.payload_len = static_cast<std::uint32_t>(payload.size());
        hdr.crc32 = crc32_ieee(payload);
        hdr.seq_no = seq;

        std::memcpy(ring_ + write_offset, &hdr, sizeof(FrameHeader));
        if (!payload.empty()) {
            std::memcpy(ring_ + write_offset + sizeof(FrameHeader), payload.data(), payload.size());
        }

        ctrl_->frames_sent.fetch_add(1, std::memory_order_relaxed);
        ctrl_->write_pos.store(cursor + frame_bytes, std::memory_order_release);
        return true;
    }

    void close_stream() noexcept {
        ctrl_->closed.store(1, std::memory_order_release);
    }

    [[nodiscard]] std::uint64_t frames_sent() const noexcept {
        return ctrl_->frames_sent.load(std::memory_order_relaxed);
    }

private:
    SpscProducer(ShmControlBlock* ctrl, std::uint8_t* ring, std::size_t cap) noexcept
        : ctrl_(ctrl), ring_(ring), capacity_(cap), mask_(cap - 1) {}

    ShmControlBlock* ctrl_;
    std::uint8_t* ring_;
    std::size_t capacity_;
    std::size_t mask_;
    std::uint64_t cached_read_pos_{0};
    std::uint32_t next_seq_{0};
};

/// Wait-free SPSC consumer delivering zero-copy `std::span<const uint8_t>` views directly
/// into the mapped shared-memory ring buffer before advancing `read_pos`.
class SpscConsumer {
public:
    static SpscConsumer attach(std::span<std::uint8_t> region) {
        if (region.size() <= kHeaderBytes + 64) {
            throw std::invalid_argument("shared region too small");
        }
        auto* ctrl = reinterpret_cast<ShmControlBlock*>(region.data());
        std::atomic_thread_fence(std::memory_order_acquire);
        if (ctrl->magic != kShmMagic || ctrl->version != kProtocolVersion) {
            throw std::runtime_error("invalid shared memory magic or protocol version");
        }
        const std::size_t cap = static_cast<std::size_t>(ctrl->capacity_bytes);
        if (cap != region.size() - kHeaderBytes || !std::has_single_bit(cap)) {
            throw std::runtime_error("corrupted shared memory ring capacity");
        }
        return SpscConsumer(ctrl, region.data() + kHeaderBytes, cap);
    }

    /// Invokes `handler(ZeroCopyFrameView)` in-place over shared memory without copying bytes,
    /// then releases the ring slot via store-release on `read_pos`.
    template <typename Fn>
    ReadResultTag poll_one(Fn&& handler) noexcept {
        std::uint64_t r = ctrl_->read_pos.load(std::memory_order_relaxed);

        while (true) {
            if (r == cached_write_pos_) {
                cached_write_pos_ = ctrl_->write_pos.load(std::memory_order_acquire);
                if (r == cached_write_pos_) {
                    if (ctrl_->closed.load(std::memory_order_acquire) != 0) {
                        return ReadResultTag::closed;
                    }
                    return ReadResultTag::empty;
                }
            }

            const std::size_t offset = static_cast<std::size_t>(r & mask_);
            FrameHeader hdr{};
            std::memcpy(&hdr, ring_ + offset, sizeof(FrameHeader));

            if ((hdr.flags & kFlagWrapSkip) != 0) {
                const std::size_t skip_total = sizeof(FrameHeader) + static_cast<std::size_t>(hdr.payload_len);
                r += skip_total;
                ctrl_->read_pos.store(r, std::memory_order_release);
                continue;
            }

            const std::size_t frame_total =
                sizeof(FrameHeader) + align_up_8(static_cast<std::size_t>(hdr.payload_len));
            const std::span<const std::uint8_t> payload_span(
                ring_ + offset + sizeof(FrameHeader),
                static_cast<std::size_t>(hdr.payload_len)
            );

            const std::uint32_t actual_crc = crc32_ieee(payload_span);
            if (actual_crc != hdr.crc32) {
                ctrl_->crc_failures.fetch_add(1, std::memory_order_relaxed);
                ctrl_->read_pos.store(r + frame_total, std::memory_order_release);
                return ReadResultTag::crc_mismatch;
            }

            handler(ZeroCopyFrameView{hdr.msg_type, hdr.seq_no, payload_span});
            ctrl_->frames_received.fetch_add(1, std::memory_order_relaxed);
            ctrl_->read_pos.store(r + frame_total, std::memory_order_release);
            return ReadResultTag::ok;
        }
    }

private:
    SpscConsumer(ShmControlBlock* ctrl, std::uint8_t* ring, std::size_t cap) noexcept
        : ctrl_(ctrl), ring_(ring), capacity_(cap), mask_(cap - 1) {}

    ShmControlBlock* ctrl_;
    std::uint8_t* ring_;
    std::size_t capacity_;
    std::size_t mask_;
    std::uint64_t cached_write_pos_{0};
};

} // namespace shm_ipc

#endif // SHM_RINGBUF_IPC_RING_BUFFER_HPP_
