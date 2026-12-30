#ifndef SHM_RINGBUF_IPC_OS_SHM_HPP_
#define SHM_RINGBUF_IPC_OS_SHM_HPP_

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace shm_ipc {

/// Cross-platform RAII named OS shared-memory region (POSIX `shm_open`/`mmap`, Win32 `CreateFileMappingA`).
class SharedMemoryRegion {
public:
    static SharedMemoryRegion create(std::string_view name, std::size_t size_bytes) {
        return SharedMemoryRegion(name, size_bytes, true);
    }

    static SharedMemoryRegion open(std::string_view name, std::size_t size_bytes) {
        return SharedMemoryRegion(name, size_bytes, false);
    }

    ~SharedMemoryRegion() noexcept { close(); }

    SharedMemoryRegion(const SharedMemoryRegion&) = delete;
    SharedMemoryRegion& operator=(const SharedMemoryRegion&) = delete;

    SharedMemoryRegion(SharedMemoryRegion&& other) noexcept
        : name_(std::move(other.name_)),
          ptr_(std::exchange(other.ptr_, nullptr)),
          size_(std::exchange(other.size_, 0)),
          is_owner_(std::exchange(other.is_owner_, false))
#ifdef _WIN32
          ,
          mapping_handle_(std::exchange(other.mapping_handle_, nullptr))
#else
          ,
          fd_(std::exchange(other.fd_, -1))
#endif
    {
    }

    SharedMemoryRegion& operator=(SharedMemoryRegion&& other) noexcept {
        if (this != &other) {
            close();
            name_ = std::move(other.name_);
            ptr_ = std::exchange(other.ptr_, nullptr);
            size_ = std::exchange(other.size_, 0);
            is_owner_ = std::exchange(other.is_owner_, false);
#ifdef _WIN32
            mapping_handle_ = std::exchange(other.mapping_handle_, nullptr);
#else
            fd_ = std::exchange(other.fd_, -1);
#endif
        }
        return *this;
    }

    [[nodiscard]] std::uint8_t* data() noexcept { return ptr_; }
    [[nodiscard]] const std::uint8_t* data() const noexcept { return ptr_; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] const std::string& name() const noexcept { return name_; }

private:
    SharedMemoryRegion(std::string_view raw_name, std::size_t size_bytes, bool create_new)
        : size_(size_bytes), is_owner_(create_new) {
        if (raw_name.empty() || size_bytes == 0) {
            throw std::invalid_argument("shared memory name and size must be non-empty");
        }

#ifdef _WIN32
        // Strip leading '/' for Win32 Local\ namespace compatibility.
        std::string clean(raw_name.front() == '/' ? raw_name.substr(1) : raw_name);
        name_ = "Local\\" + clean;
        const DWORD high = static_cast<DWORD>((static_cast<std::uint64_t>(size_bytes) >> 32) & 0xFFFFFFFFULL);
        const DWORD low = static_cast<DWORD>(size_bytes & 0xFFFFFFFFULL);

        if (create_new) {
            mapping_handle_ = CreateFileMappingA(
                INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE, high, low, name_.c_str()
            );
        } else {
            mapping_handle_ = OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, name_.c_str());
        }
        if (mapping_handle_ == nullptr) {
            throw std::runtime_error("Win32 CreateFileMappingA/OpenFileMappingA failed for " + name_);
        }
        void* view = MapViewOfFile(mapping_handle_, FILE_MAP_ALL_ACCESS, 0, 0, size_bytes);
        if (view == nullptr) {
            CloseHandle(mapping_handle_);
            mapping_handle_ = nullptr;
            throw std::runtime_error("Win32 MapViewOfFile failed for " + name_);
        }
        ptr_ = static_cast<std::uint8_t*>(view);
#else
        name_ = (raw_name.front() == '/') ? std::string(raw_name) : ("/" + std::string(raw_name));
        if (create_new) {
            shm_unlink(name_.c_str());
            fd_ = shm_open(name_.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
            if (fd_ < 0) {
                throw std::runtime_error("POSIX shm_open(O_CREAT) failed for " + name_);
            }
            if (ftruncate(fd_, static_cast<off_t>(size_bytes)) != 0) {
                ::close(fd_);
                shm_unlink(name_.c_str());
                throw std::runtime_error("POSIX ftruncate failed for " + name_);
            }
        } else {
            fd_ = shm_open(name_.c_str(), O_RDWR, 0600);
            if (fd_ < 0) {
                throw std::runtime_error("POSIX shm_open(O_RDWR) failed for " + name_);
            }
        }
        void* mapped = mmap(nullptr, size_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (mapped == MAP_FAILED) {
            ::close(fd_);
            if (create_new) {
                shm_unlink(name_.c_str());
            }
            throw std::runtime_error("POSIX mmap failed for " + name_);
        }
        ptr_ = static_cast<std::uint8_t*>(mapped);
#endif
    }

    void close() noexcept {
#ifdef _WIN32
        if (ptr_ != nullptr) {
            UnmapViewOfFile(ptr_);
            ptr_ = nullptr;
        }
        if (mapping_handle_ != nullptr) {
            CloseHandle(mapping_handle_);
            mapping_handle_ = nullptr;
        }
#else
        if (ptr_ != nullptr && size_ > 0) {
            munmap(ptr_, size_);
            ptr_ = nullptr;
        }
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
        if (is_owner_ && !name_.empty()) {
            shm_unlink(name_.c_str());
        }
#endif
        size_ = 0;
        is_owner_ = false;
    }

    std::string name_;
    std::uint8_t* ptr_{nullptr};
    std::size_t size_{0};
    bool is_owner_{false};
#ifdef _WIN32
    HANDLE mapping_handle_{nullptr};
#else
    int fd_{-1};
#endif
};

} // namespace shm_ipc

#endif // SHM_RINGBUF_IPC_OS_SHM_HPP_
