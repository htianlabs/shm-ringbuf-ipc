#include "shm_ringbuf/os_shm.hpp"
#include "shm_ringbuf/ring_buffer.hpp"

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <span>
#include <string>
#include <thread>
#include <vector>

using shm_ipc::ReadResultTag;
using shm_ipc::SharedMemoryRegion;
using shm_ipc::SpscConsumer;
using shm_ipc::SpscProducer;
using shm_ipc::ZeroCopyFrameView;

namespace {

void require_true(bool cond, const char* msg) {
    if (!cond) {
        std::cerr << "[FAIL] " << msg << "\n";
        std::exit(1);
    }
}

// Mode 1: Standalone C++20 unit test + multi-threaded zero-copy throughput/latency benchmark
int run_self_test_and_benchmark() {
    constexpr std::size_t kRingCap = 1U << 20; // 1 MiB power-of-2 ring
    constexpr std::size_t kTotalSize = shm_ipc::kHeaderBytes + kRingCap;

    auto shm = SharedMemoryRegion::create("shm_ringbuf_cpp20_self_test", kTotalSize);
    std::span<std::uint8_t> view(shm.data(), shm.size());

    auto producer = SpscProducer::initialize(view);
    auto consumer = SpscConsumer::attach(view);

    // 1. Variable-size wrap-around + CRC32 integrity verification
    for (int i = 1; i <= 5000; ++i) {
        const std::size_t len = static_cast<std::size_t>((i * 73) % 512);
        std::vector<std::uint8_t> buf(len, static_cast<std::uint8_t>(i & 0xFF));
        require_true(producer.try_publish(42, buf), "single-thread publish should fit in 1 MiB ring");

        bool got = false;
        const auto st = consumer.poll_one([&](const ZeroCopyFrameView& f) {
            require_true(f.msg_type == 42, "msg_type mismatch");
            require_true(f.seq_no == static_cast<std::uint32_t>(i), "seq_no mismatch");
            require_true(f.payload.size() == len, "payload length mismatch");
            if (len > 0) {
                require_true(f.payload[0] == static_cast<std::uint8_t>(i & 0xFF), "payload byte mismatch");
            }
            got = true;
        });
        require_true(st == ReadResultTag::ok && got, "poll_one expected ok");
    }

    // 2. Two-thread wait-free SPSC throughput benchmark (1,000,000 64-byte TLV frames)
    constexpr std::uint64_t kBenchFrames = 1'000'000;
    auto bench_shm = SharedMemoryRegion::create("shm_ringbuf_cpp20_bench", kTotalSize);
    std::span<std::uint8_t> bench_view(bench_shm.data(), bench_shm.size());
    auto bench_prod = SpscProducer::initialize(bench_view);
    auto bench_cons = SpscConsumer::attach(bench_view);

    const auto t0 = std::chrono::steady_clock::now();

    std::thread prod_thread([&]() {
        std::uint8_t payload[64]{};
        for (std::uint64_t i = 0; i < kBenchFrames; ++i) {
            std::memcpy(payload, &i, sizeof(i));
            while (!bench_prod.try_publish(7, payload)) {
                std::this_thread::yield();
            }
        }
        bench_prod.close_stream();
    });

    std::uint64_t received = 0;
    while (received < kBenchFrames) {
        const auto tag = bench_cons.poll_one([&](const ZeroCopyFrameView& f) {
            std::uint64_t embedded = 0;
            std::memcpy(&embedded, f.payload.data(), sizeof(embedded));
            require_true(embedded == received, "concurrent frame ordering mismatch");
            ++received;
        });
        if (tag == ReadResultTag::empty) {
            std::this_thread::yield();
        } else if (tag == ReadResultTag::crc_mismatch) {
            require_true(false, "unexpected CRC mismatch in concurrent benchmark");
        }
    }

    prod_thread.join();
    const auto elapsed = std::chrono::steady_clock::now() - t0;
    const double secs = std::chrono::duration<double>(elapsed).count();
    const double mps = static_cast<double>(kBenchFrames) / secs;
    const double ns_per_msg = (secs * 1e9) / static_cast<double>(kBenchFrames);

    std::cout << "================================================================\n"
              << " shm-ringbuf-ipc :: C++20 Wait-Free SPSC Shared-Memory Benchmark\n"
              << "================================================================\n"
              << "Frames Transferred : " << kBenchFrames << " (64B payload + 16B TLV/CRC32 header)\n"
              << "Throughput         : " << static_cast<std::uint64_t>(mps) << " frames/sec\n"
              << "Mean Latency/Frame : " << ns_per_msg << " ns/frame (zero syscalls on hot path)\n"
              << "================================================================\n"
              << "[PASS] C++20 lock-free shared-memory ring buffer tests & benchmark\n";
    return 0;
}

// Mode 2: Cross-process producer mode (`--produce <shm_name> <count>`) invoked by Rust integration test!
int run_cross_process_producer(const char* shm_name, int count) {
    constexpr std::size_t kRingCap = 1U << 18; // 256 KiB ring
    constexpr std::size_t kTotalSize = shm_ipc::kHeaderBytes + kRingCap;

    auto shm = SharedMemoryRegion::open(shm_name, kTotalSize);
    std::span<std::uint8_t> view(shm.data(), shm.size());
    auto producer = SpscProducer::initialize(view);

    for (int i = 0; i < count; ++i) {
        const std::string msg = "cpp20->rust:frame#" + std::to_string(i);
        const std::span<const std::uint8_t> bytes(
            reinterpret_cast<const std::uint8_t*>(msg.data()), msg.size()
        );
        while (!producer.try_publish(101, bytes)) {
            std::this_thread::yield();
        }
    }
    producer.close_stream();
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string(argv[1]) == "--produce") {
        return run_cross_process_producer(argv[2], std::atoi(argv[3]));
    }
    return run_self_test_and_benchmark();
}
