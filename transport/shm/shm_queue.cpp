#include <cmw/transport/shm/shm_queue.h>
#include <cmw/transport/shm/zero_copy.h>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/shm.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <new>
#include <thread>

namespace hnu {
namespace cmw {
namespace transport {
namespace {

constexpr int kReaders = 64;
constexpr int kWriterLease = kReaders + 1;
constexpr auto kTimeout = std::chrono::seconds(1);
constexpr auto kRetryDelay = std::chrono::microseconds(50);
static_assert(__atomic_always_lock_free(sizeof(uint64_t), nullptr),
              "SHM cursors require lock-free 64-bit atomics");

// Linux flock serializes publishers and membership changes. Independent OFD
// record locks track lifetime: byte 0 for all users, byte 1+i for reader i.
// They disappear on process exit, including _exit and SIGKILL.
bool Lease(int fd, int byte, short type) {
    struct flock request{};
    request.l_type = type;
    request.l_whence = SEEK_SET;
    request.l_start = byte;
    request.l_len = 1;
    return fcntl(fd, F_OFD_SETLK, &request) == 0;
}

bool Exclusive(int fd, std::chrono::steady_clock::time_point deadline) {
    do {
        if (flock(fd, LOCK_EX | LOCK_NB) == 0) return true;
        if (errno != EWOULDBLOCK && errno != EINTR) return false;
        std::this_thread::sleep_for(kRetryDelay);
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

struct Unlock {
    int fd;
    ~Unlock() { flock(fd, LOCK_UN); }
};

// The POSIX object inode ties a System V segment to this channel instance.
// In particular, a zero-filled or stale control page cannot authorize an
// IPC_RMID on an unrelated segment whose numeric id happens to match.
constexpr uint64_t kFormat = 0x434d5753484d0002ULL;
struct DataHeader {
    uint64_t format;
    uint64_t owner;
    uint64_t ceiling;
};

// Loaned blocks use a distinct namespace and start the payload on a cache
// line. The stride is a multiple of 64 in every ShmConf size class.
constexpr size_t kPayloadOffset = 64 - sizeof(DataHeader);
static_assert(2 * sizeof(uint64_t) + 2 * ID_SIZE <= kPayloadOffset,
              "length and MessageInfo must fit before the loaned payload");

size_t SegmentBytes(ShmConf& conf) {
    return sizeof(DataHeader) + conf.block_num() * conf.block_buf_size();
}

char* MapChecked(int id, uint64_t owner, ShmConf* conf, int flags = 0) {
    struct shmid_ds stat{};
    if (id < 0 || shmctl(id, IPC_STAT, &stat) != 0 ||
        stat.shm_perm.cuid != getuid() || stat.shm_segsz < sizeof(DataHeader)) return nullptr;
    auto* ptr = static_cast<char*>(shmat(id, nullptr, flags));
    if (ptr == reinterpret_cast<char*>(-1)) return nullptr;
    DataHeader header;
    std::memcpy(&header, ptr, sizeof(header));
    ShmConf layout(header.ceiling);
    if (header.format != kFormat || header.owner != owner ||
        header.ceiling != layout.ceiling_msg_size() || stat.shm_segsz != SegmentBytes(layout)) {
        shmdt(ptr);
        return nullptr;
    }
    if (conf) conf->Update(header.ceiling);
    return ptr;
}

}  // namespace

struct ShmQueue::Control {
    struct alignas(64) Reader {
        std::atomic<uint64_t> next{0};
    };
    uint64_t owner = 0;
    // Only change the active index once the next mapping is fully initialized.
    // Retain the old id across the switch so a later opener can clean it up.
    int segments[2] = {-1, -1};
    std::atomic<unsigned> active{0};
    uint64_t readers = 0;
    std::atomic<uint64_t> published{0};
    Reader slots[kReaders];

    int Segment() const { return segments[active.load(std::memory_order_acquire)]; }

    void Retire(unsigned index) {
        const int id = segments[index];
        if (auto* ptr = MapChecked(id, owner, nullptr)) {
            shmctl(id, IPC_RMID, nullptr);
            shmdt(ptr);
        }
        segments[index] = -1;
    }
};

std::unique_ptr<ShmQueue> ShmQueue::Open(uint64_t host, uint64_t channel, bool reader) {
    return OpenImpl(host, channel, reader, false);
}

std::shared_ptr<ShmQueue> ShmQueue::OpenLoaned(uint64_t host, uint64_t channel, bool reader) {
    return OpenImpl(host, channel, reader, true);
}

std::unique_ptr<ShmQueue> ShmQueue::OpenImpl(uint64_t host, uint64_t channel,
                                              bool reader, bool loaned) {
    std::unique_ptr<ShmQueue> queue(new ShmQueue);
    const char* prefix = loaned ? "/cmw-shm-loan-v1-" : "/cmw-shm-v2-";
    queue->name_ = prefix + std::to_string(getuid()) + "-" +
                   std::to_string(host) + "-" + std::to_string(channel);
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    do {
        const int fd = shm_open(queue->name_.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
        queue->fd_ = fd;
        if (fd < 0 || !Exclusive(fd, deadline)) return nullptr;
        struct stat st{};
        if (fstat(fd, &st) != 0) return nullptr;
        if (!st.st_nlink) {
            // The last closer unlinked this object between open and flock.
            close(fd);
            queue->fd_ = -1;
            continue;
        }
        Unlock unlock{fd};
        if (!queue->Register(reader, st.st_ino, st.st_size)) return nullptr;
        return queue;
    } while (std::chrono::steady_clock::now() < deadline);
    return nullptr;
}

bool ShmQueue::Register(bool reader, uint64_t owner, size_t bytes) {
    const bool first = Lease(fd_, 0, F_WRLCK);
    if (!first && errno != EAGAIN && errno != EACCES) return false;
    if (!bytes) {
        if (!first || posix_fallocate(fd_, 0, sizeof(Control)) != 0) return false;
    } else if (bytes != sizeof(Control)) {
        return false;
    }
    void* ptr = mmap(nullptr, sizeof(Control), PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
    if (ptr == MAP_FAILED) return false;
    auto* state = static_cast<Control*>(ptr);
    if (first) {
        // No surviving endpoint, even if the previous run ended abruptly.
        if (bytes && state->owner == owner) {
            state->Retire(0);
            state->Retire(1);
        }
        state = new (ptr) Control{};
        state->owner = owner;
    }
    if (state->owner != owner || !Lease(fd_, 0, F_RDLCK)) {
        munmap(ptr, sizeof(Control));
        return false;
    }
    control_ = state;
    if (!reader) return true;
    for (int i = 0; i < kReaders; ++i) {
        if (Lease(fd_, i + 1, F_WRLCK)) {
            reader_ = i;
            issued_ = state->published.load();
            state->slots[i].next.store(issued_);
            state->readers |= uint64_t{1} << i;
            return true;
        }
    }
    return false;
}

ShmQueue::~ShmQueue() {
    if (mapping_) shmdt(mapping_);
    if (control_) {
        // If a publisher is suspended, closing still releases our OFD locks.
        // A surviving writer will reap the abandoned cursor on demand.
        if (Exclusive(fd_, std::chrono::steady_clock::now() + kTimeout)) {
            if (reader_ >= 0) control_->readers &= ~(uint64_t{1} << reader_);
            if (Lease(fd_, 0, F_WRLCK)) {
                control_->Retire(0);
                control_->Retire(1);
                shm_unlink(name_.c_str());
            }
            // close releases both the membership lock and the lifetime leases.
            close(fd_);
            fd_ = -1;
        }
        munmap(control_, sizeof(Control));
    }
    if (fd_ >= 0) close(fd_);
}

bool ShmQueue::Attach(int id) {
    if (id == mapped_id_) return true;
    auto* ptr = MapChecked(id, control_->owner, &conf_, reader_ >= 0 ? SHM_RDONLY : 0);
    if (!ptr) return false;
    if (mapping_) shmdt(mapping_);
    mapping_ = ptr;
    mapped_id_ = id;
    return true;
}

bool ShmQueue::Grow(size_t size) {
    ShmConf next(size);
    const unsigned old = control_->active.load();
    const unsigned target = 1 - old;
    control_->Retire(target);
    const int id = shmget(IPC_PRIVATE, SegmentBytes(next), IPC_CREAT | 0600);
    if (id < 0) return false;
    control_->segments[target] = id;
    auto* ptr = static_cast<char*>(shmat(id, nullptr, 0));
    if (ptr == reinterpret_cast<char*>(-1)) {
        shmctl(id, IPC_RMID, nullptr);
        control_->segments[target] = -1;
        return false;
    }
    const DataHeader header{kFormat, control_->owner, next.ceiling_msg_size()};
    std::memcpy(ptr, &header, sizeof(header));
    control_->active.store(target, std::memory_order_release);
    control_->Retire(old);
    if (mapping_) shmdt(mapping_);
    mapping_ = ptr;
    mapped_id_ = id;
    conf_.Update(next.ceiling_msg_size());
    return true;
}

bool ShmQueue::HasSpace(uint64_t pos, bool growing) {
    for (uint64_t mask = control_->readers; mask; mask &= mask - 1) {
        const int i = __builtin_ctzll(mask);
        const uint64_t pending = pos - control_->slots[i].next.load(std::memory_order_acquire);
        if (pending == 0 || (!growing && pending < conf_.block_num())) continue;
        // Only a confirmed exit can release an unread slot. A slow or paused
        // process retains its lease regardless of the time it has spent here.
        if (!Lease(fd_, i + 1, F_WRLCK)) return false;
        control_->readers &= ~(uint64_t{1} << i);
        Lease(fd_, i + 1, F_UNLCK);
    }
    return true;
}

char* ShmQueue::Block(uint64_t pos) {
    return mapping_ + sizeof(DataHeader) + (pos % conf_.block_num()) * conf_.block_buf_size();
}

// Called under the membership lock. Only a full ring or a pending remap is
// retryable. Mapping failures are reported immediately to the sender.
bool ShmQueue::Prepare(uint64_t pos, size_t size, bool* retry) {
    *retry = false;
    if (!Attach(control_->Segment())) return false;
    const bool grow = !mapping_ || size > conf_.ceiling_msg_size();
    if (!HasSpace(pos, grow)) {
        *retry = true;
        return false;
    }
    return !grow || Grow(size);
}

bool ShmQueue::Write(const char* data, size_t size, const MessageInfo& info) {
    if (reader_ >= 0 || !data || !size || size > ShmConf::MaxMessageSize()) return false;
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    do {
        if (!Exclusive(fd_, deadline)) return false;
        {
            Unlock unlock{fd_};
            if (!control_->readers) return true;  // Volatile: no history for late joiners.
            const uint64_t pos = Published();
            bool retry;
            if (Prepare(pos, size, &retry)) {
                char* block = Block(pos);
                const uint64_t length = size;
                std::memcpy(block, &length, sizeof(length));
                if (!info.SerializeTo(block + sizeof(length), MessageInfo::kSize)) return false;
                std::memcpy(block + sizeof(length) + MessageInfo::kSize, data, size);
                control_->published.store(pos + 1, std::memory_order_release);
                return true;
            }
            if (!retry) return false;
        }
        // Do not hold the publisher lock while waiting for a read or disconnect.
        std::this_thread::sleep_for(kRetryDelay);
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

uint64_t ShmQueue::Published() const {
    return control_->published.load(std::memory_order_acquire);
}

bool ShmQueue::Read(std::string* data, MessageInfo* info, uint64_t* position) {
    if (reader_ < 0 || !data || !info) return false;
    auto& cursor = control_->slots[reader_].next;
    const uint64_t pos = cursor.load(std::memory_order_relaxed);
    if (pos == Published()) return false;

    // The cursor pins this frame AND the segment until both copies finish.
    if (!Attach(control_->Segment()) || !mapping_) return false;
    const char* block = Block(pos);
    uint64_t length;
    std::memcpy(&length, block, sizeof(length));
    if (!length || length > conf_.ceiling_msg_size() ||
        !info->DeserializeFrom(block + sizeof(length), MessageInfo::kSize)) return false;
    data->assign(block + sizeof(length) + MessageInfo::kSize, length);
    if (position) *position = pos;
    cursor.store(pos + 1, std::memory_order_release);
    return true;
}

uint8_t* ShmQueue::Reserve(size_t size) {
    if (!size || size > ShmConf::MaxMessageSize() || writer_busy_.exchange(true)) return nullptr;
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    // A separate OFD lock keeps other publishers off this slot while application
    // code fills it. Subscribers can still join and leave during that time.
    while (!Lease(fd_, kWriterLease, F_WRLCK)) {
        if ((errno != EAGAIN && errno != EACCES && errno != EINTR) ||
            std::chrono::steady_clock::now() >= deadline) {
            writer_busy_.store(false);
            return nullptr;
        }
        std::this_thread::sleep_for(kRetryDelay);
    }
    do {
        if (!Exclusive(fd_, deadline)) break;
        {
            Unlock unlock{fd_};
            const uint64_t pos = Published();
            bool retry;
            if (Prepare(pos, size, &retry)) {
                return reinterpret_cast<uint8_t*>(Block(pos) + kPayloadOffset);
            }
            if (!retry) break;
        }
        std::this_thread::sleep_for(kRetryDelay);
    } while (std::chrono::steady_clock::now() < deadline);
    ReleaseWriter();
    return nullptr;
}

bool ShmQueue::Commit(size_t size, const MessageInfo& info) {
    // The reservation is exclusive until ReleaseWriter, even across processes.
    // The application has already written the payload directly into Block(pos).
    const auto pos = Published();
    char* block = Block(pos);
    const uint64_t length = size;
    std::memcpy(block, &length, sizeof(length));
    if (!info.SerializeTo(block + sizeof(length), MessageInfo::kSize)) return false;
    control_->published.store(pos + 1, std::memory_order_release);
    return true;
}

void ShmQueue::ReleaseWriter() {
    Lease(fd_, kWriterLease, F_UNLCK);
    writer_busy_.store(false);
}

std::shared_ptr<const ReadableLoan> ShmQueue::Take(MessageInfo* info) {
    std::lock_guard<std::mutex> lock(read_mutex_);
    if (issued_ == Published()) return nullptr;
    if (!Attach(control_->Segment()) || !mapping_) return nullptr;
    const char* block = Block(issued_);
    uint64_t length;
    std::memcpy(&length, block, sizeof(length));
    if (!length || length > conf_.ceiling_msg_size() ||
        !info->DeserializeFrom(block + sizeof(length), MessageInfo::kSize)) return nullptr;

    // A resize can only occur after every outstanding loan has been returned.
    pinned_.resize(conf_.block_num());
    std::shared_ptr<ReadableLoan> loan(new ReadableLoan);
    loan->queue_ = shared_from_this();
    loan->data_ = reinterpret_cast<const uint8_t*>(block + kPayloadOffset);
    loan->size_ = length;
    loan->position_ = issued_;
    pinned_[issued_ % pinned_.size()] = true;
    ++issued_;
    return loan;
}

void ShmQueue::ReleaseRead(uint64_t pos) {
    std::lock_guard<std::mutex> lock(read_mutex_);
    pinned_[pos % pinned_.size()] = false;
    auto& cursor = control_->slots[reader_].next;
    auto oldest = cursor.load(std::memory_order_relaxed);
    if (oldest != pos) return;
    // Later samples may already have been returned on other worker threads.
    while (oldest != issued_ && !pinned_[oldest % pinned_.size()]) ++oldest;
    cursor.store(oldest, std::memory_order_release);
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
