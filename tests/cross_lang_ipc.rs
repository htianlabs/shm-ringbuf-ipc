use shm_ringbuf_ipc::os_shm::OsSharedMemory;
use shm_ringbuf_ipc::{PollStatus, SpscConsumer, SpscProducer, HEADER_BYTES, SHM_MAGIC};
use std::env;
use std::process::Command;
use std::ptr;
use std::thread;
use std::time::Duration;

#[test]
fn rust_spsc_wraparound_and_crc32_verification() {
    let ring_cap = 1 << 16; // 64 KiB
    let total = HEADER_BYTES + ring_cap;
    let shm = OsSharedMemory::create("shm_ringbuf_rust_unit", total).unwrap();

    let mut prod = unsafe { SpscProducer::init_raw(shm.as_mut_ptr(), shm.len()) }.unwrap();
    let mut cons = unsafe { SpscConsumer::attach_raw(shm.as_mut_ptr(), shm.len()) }.unwrap();

    for i in 1..=3_000_u32 {
        let payload_len = ((i as usize) * 53) % 300;
        let payload = vec![(i & 0xFF) as u8; payload_len];
        assert!(prod.try_publish(9, &payload));

        let mut verified = false;
        let st = cons
            .poll_one(|msg_type, seq, slice| {
                assert_eq!(msg_type, 9);
                assert_eq!(seq, i);
                assert_eq!(slice, payload.as_slice());
                verified = true;
            })
            .unwrap();
        assert_eq!(st, PollStatus::FrameProcessed);
        assert!(verified);
    }
}

#[test]
fn cross_process_cpp20_producer_to_rust_consumer_ipc() {
    let Ok(cpp_bin) = env::var("CPP_PRODUCER_BIN") else {
        // Allows pure `cargo test` without C++ binary set, while CI always sets CPP_PRODUCER_BIN!
        return;
    };

    let ring_cap = 1 << 18; // 256 KiB
    let total = HEADER_BYTES + ring_cap;
    let shm_name = "shm_ringbuf_cross_cpp20_rust";
    let shm = OsSharedMemory::create(shm_name, total).unwrap();

    // Zero magic before spawning C++20 producer process so we wait until C++ publishes SHM_MAGIC.
    unsafe {
        ptr::write_bytes(shm.as_mut_ptr(), 0, HEADER_BYTES);
    }

    let frame_count = 25_000_u32;
    let mut child = Command::new(&cpp_bin)
        .args(["--produce", shm_name, &frame_count.to_string()])
        .spawn()
        .expect("failed to spawn C++20 producer binary");

    // Spin-wait until C++20 process finishes initializing the control block and sets SHM_MAGIC.
    for _ in 0..5_000 {
        let magic = unsafe { ptr::read_volatile(shm.as_mut_ptr().cast::<u64>()) };
        if magic == SHM_MAGIC {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }

    let mut consumer = unsafe { SpscConsumer::attach_raw(shm.as_mut_ptr(), shm.len()) }
        .expect("Rust consumer must attach to C++20 shared memory control block");

    let mut received = 0_u32;
    loop {
        match consumer
            .poll_one(|msg_type, seq, bytes| {
                assert_eq!(msg_type, 101);
                assert_eq!(seq, received + 1);
                let expected = format!("cpp20->rust:frame#{received}");
                assert_eq!(bytes, expected.as_bytes());
                received += 1;
            })
            .expect("CRC32 across C++20 -> Rust shared memory must match")
        {
            PollStatus::FrameProcessed => {
                if received == frame_count {
                    break;
                }
            }
            PollStatus::Empty => thread::yield_now(),
            PollStatus::StreamClosed => break,
        }
    }

    let exit = child.wait().unwrap();
    assert!(exit.success());
    assert_eq!(received, frame_count);
}
