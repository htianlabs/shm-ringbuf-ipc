//! Zero-dependency cross-platform named OS shared memory (`Win32` & `POSIX`) for Rust.

use std::ffi::CString;
use std::io;
use std::ptr::NonNull;

pub struct OsSharedMemory {
    ptr: NonNull<u8>,
    size: usize,
    #[cfg(windows)]
    handle: *mut std::ffi::c_void,
    #[cfg(unix)]
    fd: i32,
    #[cfg(unix)]
    posix_name: CString,
    #[cfg(unix)]
    is_owner: bool,
}

unsafe impl Send for OsSharedMemory {}
unsafe impl Sync for OsSharedMemory {}

impl OsSharedMemory {
    pub fn create(name: &str, size: usize) -> io::Result<Self> {
        Self::open_impl(name, size, true)
    }

    pub fn open(name: &str, size: usize) -> io::Result<Self> {
        Self::open_impl(name, size, false)
    }

    #[inline]
    pub fn as_mut_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.size
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.size == 0
    }
}

#[cfg(windows)]
mod imp {
    use super::*;
    use std::ffi::c_void;
    use std::ptr;

    const INVALID_HANDLE_VALUE: *mut c_void = -1_isize as *mut c_void;
    const PAGE_READWRITE: u32 = 0x04;
    const FILE_MAP_ALL_ACCESS: u32 = 0x000F_001F;

    unsafe extern "system" {
        fn CreateFileMappingA(
            h_file: *mut c_void,
            lp_attributes: *mut c_void,
            fl_protect: u32,
            dw_max_size_high: u32,
            dw_max_size_low: u32,
            lp_name: *const i8,
        ) -> *mut c_void;
        fn OpenFileMappingA(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            lp_name: *const i8,
        ) -> *mut c_void;
        fn MapViewOfFile(
            h_file_mapping_object: *mut c_void,
            dw_desired_access: u32,
            dw_file_offset_high: u32,
            dw_file_offset_low: u32,
            dw_number_of_bytes_to_map: usize,
        ) -> *mut c_void;
        fn UnmapViewOfFile(lp_base_address: *const c_void) -> i32;
        fn CloseHandle(h_object: *mut c_void) -> i32;
    }

    impl OsSharedMemory {
        pub(super) fn open_impl(raw_name: &str, size: usize, create: bool) -> io::Result<Self> {
            let clean = raw_name.strip_prefix('/').unwrap_or(raw_name);
            let full_name = CString::new(format!("Local\\{clean}"))
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

            let high = ((size as u64) >> 32) as u32;
            let low = (size as u64 & 0xFFFF_FFFF) as u32;

            let handle = unsafe {
                if create {
                    CreateFileMappingA(
                        INVALID_HANDLE_VALUE,
                        ptr::null_mut(),
                        PAGE_READWRITE,
                        high,
                        low,
                        full_name.as_ptr(),
                    )
                } else {
                    OpenFileMappingA(FILE_MAP_ALL_ACCESS, 0, full_name.as_ptr())
                }
            };
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }

            let view = unsafe { MapViewOfFile(handle, FILE_MAP_ALL_ACCESS, 0, 0, size) };
            let Some(non_null) = NonNull::new(view.cast::<u8>()) else {
                let err = io::Error::last_os_error();
                unsafe {
                    CloseHandle(handle);
                }
                return Err(err);
            };

            Ok(Self {
                ptr: non_null,
                size,
                handle,
            })
        }
    }

    impl Drop for OsSharedMemory {
        fn drop(&mut self) {
            unsafe {
                UnmapViewOfFile(self.ptr.as_ptr().cast::<c_void>());
                CloseHandle(self.handle);
            }
        }
    }
}

#[cfg(unix)]
mod imp {
    use super::*;
    use std::ffi::c_void;
    use std::ptr;

    const O_RDWR: i32 = 0x0002;
    const O_CREAT: i32 = 0x0040;
    const O_EXCL: i32 = 0x0080;
    const PROT_READ: i32 = 0x1;
    const PROT_WRITE: i32 = 0x2;
    const MAP_SHARED: i32 = 0x01;
    const MAP_FAILED: *mut c_void = -1_isize as *mut c_void;

    unsafe extern "C" {
        fn shm_open(name: *const i8, oflag: i32, mode: u32) -> i32;
        fn shm_unlink(name: *const i8) -> i32;
        fn ftruncate(fd: i32, length: i64) -> i32;
        fn mmap(
            addr: *mut c_void,
            len: usize,
            prot: i32,
            flags: i32,
            fd: i32,
            offset: i64,
        ) -> *mut c_void;
        fn munmap(addr: *mut c_void, len: usize) -> i32;
        fn close(fd: i32) -> i32;
    }

    impl OsSharedMemory {
        pub(super) fn open_impl(raw_name: &str, size: usize, create: bool) -> io::Result<Self> {
            let formatted = if raw_name.starts_with('/') {
                raw_name.to_owned()
            } else {
                format!("/{raw_name}")
            };
            let posix_name = CString::new(formatted)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

            let fd = unsafe {
                if create {
                    shm_unlink(posix_name.as_ptr());
                    let fd = shm_open(posix_name.as_ptr(), O_CREAT | O_EXCL | O_RDWR, 0o600);
                    if fd < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    if ftruncate(fd, size as i64) != 0 {
                        let err = io::Error::last_os_error();
                        close(fd);
                        shm_unlink(posix_name.as_ptr());
                        return Err(err);
                    }
                    fd
                } else {
                    let fd = shm_open(posix_name.as_ptr(), O_RDWR, 0o600);
                    if fd < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    fd
                }
            };

            let mapped = unsafe {
                mmap(
                    ptr::null_mut(),
                    size,
                    PROT_READ | PROT_WRITE,
                    MAP_SHARED,
                    fd,
                    0,
                )
            };
            if mapped == MAP_FAILED || mapped.is_null() {
                let err = io::Error::last_os_error();
                unsafe {
                    close(fd);
                    if create {
                        shm_unlink(posix_name.as_ptr());
                    }
                }
                return Err(err);
            }

            Ok(Self {
                ptr: NonNull::new(mapped.cast::<u8>()).unwrap(),
                size,
                fd,
                posix_name,
                is_owner: create,
            })
        }
    }

    impl Drop for OsSharedMemory {
        fn drop(&mut self) {
            unsafe {
                munmap(self.ptr.as_ptr().cast::<c_void>(), self.size);
                close(self.fd);
                if self.is_owner {
                    shm_unlink(self.posix_name.as_ptr());
                }
            }
        }
    }
}
