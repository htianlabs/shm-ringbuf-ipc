# `shm-ringbuf-ipc`

[![CI](https://github.com/htianlabs/shm-ringbuf-ipc/actions/workflows/ci.yml/badge.svg)](https://github.com/htianlabs/shm-ringbuf-ipc/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/htianlabs/shm-ringbuf-ipc?color=brightgreen)](https://github.com/htianlabs/shm-ringbuf-ipc/releases)
[![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)](./include/shm_ringbuf/ring_buffer.hpp)
[![Rust](https://img.shields.io/badge/Rust-2021-orange.svg)](./src/lib.rs)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)

Zero-copy, cache-line-isolated **wait-free Single-Producer Single-Consumer (SPSC) shared-memory ring buffer** and **TLV + CRC32 binary frame bus** operating across **Modern C++20** and **Rust** processes with **zero kernel syscalls on the hot path**.

Built by **Hongliang Tian** ([H. Tian Labs](https://htianlabs.com)) for ultra-low-latency local sidecars, native SDK bridges (JNI/NDK ↔ daemon), media frame pipelines, and real-time instrumentation.

---

## Binary Memory Layout (Identical Across C++20 & Rust)

```text
+-------------------------------------------------------------------------------+
| Offset 0..64    (Cache Line 0 - Immutable Metadata & Stream Lifecycle)        |
|   magic="SHMRBUF1" | version=1 | capacity_bytes | capacity_mask | closed_flag |
+-------------------------------------------------------------------------------+
| Offset 64..128  (Cache Line 1 - Producer Hot Line, alignas(64))               |
|   atomic<uint64_t> write_pos   | 56 bytes padding (eliminates false sharing)  |
+-------------------------------------------------------------------------------+
| Offset 128..192 (Cache Line 2 - Consumer Hot Line, alignas(64))               |
|   atomic<uint64_t> read_pos    | 56 bytes padding (eliminates false sharing)  |
+-------------------------------------------------------------------------------+
| Offset 192..256 (Cache Line 3 - Operational Telemetry)                        |
|   frames_sent | frames_received | crc_failures                                |
+-------------------------------------------------------------------------------+
| Offset 256..N   (Power-of-Two Contiguous Data Ring)                           |
|   [16B FrameHeader: msg_type | flags | payload_len | crc32 | seq_no][Payload] |
+-------------------------------------------------------------------------------+
```

---

## Key Systems Engineering Techniques

1. **False-Sharing Elimination (`64-Byte` Cache-Line Isolation)**:
   `write_pos` and `read_pos` reside on dedicated 64-byte CPU cache lines (`offset 64` and `offset 128`), preventing L1/L2 MESI cache-line ping-pong between producer and consumer cores.
2. **Cached Cursor Traffic Suppression (Lamport / Rigtorp Optimization)**:
   The producer caches `read_pos` locally and only issues an `Acquire` load on `ctrl->read_pos` when the local free-space estimate runs out—eliminating cross-core coherence reads on >99% of frame publishes.
3. **Zero-Copy Contiguous Wrap Markers (`kFlagWrapSkip`)**:
   Whenever a variable-length frame would straddle the end of the ring, the producer writes a lightweight skip header in the remaining tail bytes and places the frame contiguously at offset `0`. Consumers therefore receive a direct `std::span<const uint8_t>` (C++20) or `&[u8]` (Rust) slice straight into shared memory without allocating a reassembly buffer.
4. **Cross-Language OS Shared Memory (`POSIX` & `Win32`)**:
   Ships zero-dependency RAII shared-memory wrappers using `shm_open` + `mmap` on Linux and `CreateFileMappingA` + `MapViewOfFile` on Windows, verified end-to-end by spawning a C++20 producer process feeding a Rust consumer process in CI.

---

## Build & Run Cross-Process C++20 ↔ Rust Suite

```bash
# 1. Compile & run C++20 wait-free SPSC benchmark (Linux)
g++ -std=c++20 -O3 -Wall -Wextra -Wpedantic -Werror -Iinclude cpp/shm_producer_bench.cpp -pthread -lrt -o shm_producer_bench
./shm_producer_bench

# 2. Run Rust unit tests + live C++20-Producer -> Rust-Consumer OS shared-memory integration test
CPP_PRODUCER_BIN=./shm_producer_bench cargo test -- --nocapture
```

---

## License

MIT © [Hongliang Tian](https://htianlabs.com) (`hongliang@htianlabs.com`)
