//! Cache-line-isolated, wait-free Single-Producer Single-Consumer (SPSC) shared-memory
//! ring buffer speaking an identical binary ABI (`ShmControlBlock` + 16-byte `FrameHeader`)
//! across **Modern C++20** and **Rust** processes with zero syscalls on the hot path.

pub mod os_shm;

use std::ptr;
use std::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};

pub const SHM_MAGIC: u64 = 0x5348_4D52_4255_4631; // "SHMRBUF1"
pub const PROTOCOL_VERSION: u32 = 1;
pub const HEADER_BYTES: usize = 256;
pub const FLAG_WRAP_SKIP: u16 = 0x0001;

/// Standard IEEE 802.3 CRC-32 matching `shm_ipc::crc32_ieee` in C++20 byte-for-byte.
#[inline]
pub fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[repr(C, align(8))]
#[derive(Clone, Copy, Debug, Default)]
pub struct FrameHeader {
    pub msg_type: u16,
    pub flags: u16,
    pub payload_len: u32,
    pub crc32: u32,
    pub seq_no: u32,
}

#[repr(C, align(64))]
pub struct CacheLine0 {
    pub magic: u64,
    pub version: u32,
    pub reserved0: u32,
    pub capacity_bytes: u64,
    pub capacity_mask: u64,
    pub closed: AtomicU32,
    pub _pad: [u8; 28],
}

#[repr(C, align(64))]
pub struct CacheLineCursor {
    pub pos: AtomicU64,
    pub _pad: [u8; 56],
}

#[repr(C, align(64))]
pub struct CacheLineTelemetry {
    pub frames_sent: AtomicU64,
    pub frames_received: AtomicU64,
    pub crc_failures: AtomicU64,
    pub _pad: [u8; 40],
}

/// 256-byte shared-memory control block isolating producer and consumer cursors onto
/// dedicated 64-byte CPU cache lines (`offset 64` and `offset 128`) to prevent false sharing.
#[repr(C, align(64))]
pub struct ShmControlBlock {
    pub meta: CacheLine0,
    pub write_line: CacheLineCursor,
    pub read_line: CacheLineCursor,
    pub stats: CacheLineTelemetry,
}

const _: () = assert!(std::mem::size_of::<FrameHeader>() == 16);
const _: () = assert!(std::mem::size_of::<ShmControlBlock>() == HEADER_BYTES);

#[inline]
pub const fn align_up_8(n: usize) -> usize {
    (n + 7) & !7
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpcError {
    RegionTooSmall,
    CapacityNotPowerOfTwo,
    InvalidMagicOrVersion,
    CrcMismatch { expected: u32, actual: u32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollStatus {
    Empty,
    FrameProcessed,
    StreamClosed,
}

/// Wait-free SPSC producer operating over any mutable byte slice or OS shared-memory region.
pub struct SpscProducer {
    base_ptr: *mut u8,
    capacity: usize,
    mask: usize,
    cached_read_pos: u64,
    next_seq: u32,
}

unsafe impl Send for SpscProducer {}

impl SpscProducer {
    /// Initializes a fresh shared-memory region with power-of-two ring data capacity.
    ///
    /// # Safety
    /// `region_ptr` must point to at least `region_len` writable bytes mapped for the lifetime of the producer.
    pub unsafe fn init_raw(region_ptr: *mut u8, region_len: usize) -> Result<Self, IpcError> {
        if region_len <= HEADER_BYTES + 64 {
            return Err(IpcError::RegionTooSmall);
        }
        let ring_cap = region_len - HEADER_BYTES;
        if !ring_cap.is_power_of_two() {
            return Err(IpcError::CapacityNotPowerOfTwo);
        }

        unsafe {
            ptr::write_bytes(region_ptr, 0, HEADER_BYTES);
            let ctrl = &mut *(region_ptr as *mut ShmControlBlock);
            ctrl.meta.version = PROTOCOL_VERSION;
            ctrl.meta.capacity_bytes = ring_cap as u64;
            ctrl.meta.capacity_mask = (ring_cap - 1) as u64;
            ctrl.meta.closed.store(0, Ordering::Relaxed);
            ctrl.write_line.pos.store(0, Ordering::Relaxed);
            ctrl.read_line.pos.store(0, Ordering::Relaxed);
            fence(Ordering::Release);
            ptr::write_volatile(&mut ctrl.meta.magic, SHM_MAGIC);
        }

        Ok(Self {
            base_ptr: region_ptr,
            capacity: ring_cap,
            mask: ring_cap - 1,
            cached_read_pos: 0,
            next_seq: 0,
        })
    }

    pub fn try_publish(&mut self, msg_type: u16, payload: &[u8]) -> bool {
        let aligned_payload = align_up_8(payload.len());
        let frame_bytes = std::mem::size_of::<FrameHeader>() + aligned_payload;
        if frame_bytes + std::mem::size_of::<FrameHeader>() > self.capacity {
            return false;
        }

        let ctrl = unsafe { &*(self.base_ptr as *const ShmControlBlock) };
        let ring_ptr = unsafe { self.base_ptr.add(HEADER_BYTES) };

        let w = ctrl.write_line.pos.load(Ordering::Relaxed);
        let offset = (w as usize) & self.mask;
        let tail_rem = self.capacity - offset;

        let needs_wrap = tail_rem < frame_bytes;
        let total_needed = if needs_wrap {
            tail_rem + frame_bytes
        } else {
            frame_bytes
        };

        if self.capacity - ((w - self.cached_read_pos) as usize) < total_needed {
            self.cached_read_pos = ctrl.read_line.pos.load(Ordering::Acquire);
            if self.capacity - ((w - self.cached_read_pos) as usize) < total_needed {
                return false;
            }
        }

        let mut cursor = w;
        let mut write_offset = offset;

        if needs_wrap {
            let pad_hdr = FrameHeader {
                msg_type: 0,
                flags: FLAG_WRAP_SKIP,
                payload_len: (tail_rem - std::mem::size_of::<FrameHeader>()) as u32,
                crc32: 0,
                seq_no: 0,
            };
            unsafe {
                ptr::copy_nonoverlapping(
                    (&pad_hdr as *const FrameHeader).cast::<u8>(),
                    ring_ptr.add(write_offset),
                    std::mem::size_of::<FrameHeader>(),
                );
            }
            cursor += tail_rem as u64;
            write_offset = 0;
        }

        self.next_seq = self.next_seq.wrapping_add(1);
        let hdr = FrameHeader {
            msg_type,
            flags: 0,
            payload_len: payload.len() as u32,
            crc32: crc32_ieee(payload),
            seq_no: self.next_seq,
        };

        unsafe {
            ptr::copy_nonoverlapping(
                (&hdr as *const FrameHeader).cast::<u8>(),
                ring_ptr.add(write_offset),
                std::mem::size_of::<FrameHeader>(),
            );
            if !payload.is_empty() {
                ptr::copy_nonoverlapping(
                    payload.as_ptr(),
                    ring_ptr.add(write_offset + std::mem::size_of::<FrameHeader>()),
                    payload.len(),
                );
            }
        }

        ctrl.stats.frames_sent.fetch_add(1, Ordering::Relaxed);
        ctrl.write_line
            .pos
            .store(cursor + (frame_bytes as u64), Ordering::Release);
        true
    }

    pub fn close_stream(&self) {
        let ctrl = unsafe { &*(self.base_ptr as *const ShmControlBlock) };
        ctrl.meta.closed.store(1, Ordering::Release);
    }
}

/// Wait-free SPSC consumer delivering zero-copy `&[u8]` payload slices directly from shared memory.
pub struct SpscConsumer {
    base_ptr: *mut u8,
    mask: usize,
    cached_write_pos: u64,
}

unsafe impl Send for SpscConsumer {}

impl SpscConsumer {
    /// Attaches to an initialized shared-memory ring buffer.
    ///
    /// # Safety
    /// `region_ptr` must point to a valid `region_len` shared-memory block initialized by C++20 or Rust.
    pub unsafe fn attach_raw(region_ptr: *mut u8, region_len: usize) -> Result<Self, IpcError> {
        if region_len <= HEADER_BYTES + 64 {
            return Err(IpcError::RegionTooSmall);
        }
        fence(Ordering::Acquire);
        let ctrl = unsafe { &*(region_ptr as *const ShmControlBlock) };
        let magic = unsafe { ptr::read_volatile(&ctrl.meta.magic) };
        if magic != SHM_MAGIC || ctrl.meta.version != PROTOCOL_VERSION {
            return Err(IpcError::InvalidMagicOrVersion);
        }
        let cap = ctrl.meta.capacity_bytes as usize;
        if cap != region_len - HEADER_BYTES || !cap.is_power_of_two() {
            return Err(IpcError::CapacityNotPowerOfTwo);
        }
        Ok(Self {
            base_ptr: region_ptr,
            mask: cap - 1,
            cached_write_pos: 0,
        })
    }

    /// Polls one TLV frame in-place without copying the payload out of shared memory.
    pub fn poll_one<F>(&mut self, mut on_frame: F) -> Result<PollStatus, IpcError>
    where
        F: FnMut(u16, u32, &[u8]),
    {
        let ctrl = unsafe { &*(self.base_ptr as *const ShmControlBlock) };
        let ring_ptr = unsafe { self.base_ptr.add(HEADER_BYTES) };
        let mut r = ctrl.read_line.pos.load(Ordering::Relaxed);

        loop {
            if r == self.cached_write_pos {
                self.cached_write_pos = ctrl.write_line.pos.load(Ordering::Acquire);
                if r == self.cached_write_pos {
                    if ctrl.meta.closed.load(Ordering::Acquire) != 0 {
                        return Ok(PollStatus::StreamClosed);
                    }
                    return Ok(PollStatus::Empty);
                }
            }

            let offset = (r as usize) & self.mask;
            let mut hdr = FrameHeader::default();
            unsafe {
                ptr::copy_nonoverlapping(
                    ring_ptr.add(offset),
                    (&mut hdr as *mut FrameHeader).cast::<u8>(),
                    std::mem::size_of::<FrameHeader>(),
                );
            }

            if (hdr.flags & FLAG_WRAP_SKIP) != 0 {
                let skip_total =
                    (std::mem::size_of::<FrameHeader>() + (hdr.payload_len as usize)) as u64;
                r += skip_total;
                ctrl.read_line.pos.store(r, Ordering::Release);
                continue;
            }

            let payload_len = hdr.payload_len as usize;
            let frame_total = (std::mem::size_of::<FrameHeader>() + align_up_8(payload_len)) as u64;
            let payload_slice = unsafe {
                std::slice::from_raw_parts(
                    ring_ptr.add(offset + std::mem::size_of::<FrameHeader>()),
                    payload_len,
                )
            };

            let actual_crc = crc32_ieee(payload_slice);
            if actual_crc != hdr.crc32 {
                ctrl.stats.crc_failures.fetch_add(1, Ordering::Relaxed);
                ctrl.read_line.pos.store(r + frame_total, Ordering::Release);
                return Err(IpcError::CrcMismatch {
                    expected: hdr.crc32,
                    actual: actual_crc,
                });
            }

            on_frame(hdr.msg_type, hdr.seq_no, payload_slice);
            ctrl.stats.frames_received.fetch_add(1, Ordering::Relaxed);
            ctrl.read_line.pos.store(r + frame_total, Ordering::Release);
            return Ok(PollStatus::FrameProcessed);
        }
    }
}
