#ifndef CMW_TRANSPORT_SHM_SHM_QUEUE_H_
#define CMW_TRANSPORT_SHM_SHM_QUEUE_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <cmw/transport/message/message_info.h>
#include <cmw/transport/shm/shm_conf.h>

namespace hnu {
namespace cmw {
namespace transport {

class ReadableLoan;

// One endpoint per handle. A dispatcher shares one reader across its local
// listeners. Calls on a single handle must be serialized by its owner.
class ShmQueue : public std::enable_shared_from_this<ShmQueue> {
 public:
    static std::unique_ptr<ShmQueue> Open(uint64_t host, uint64_t channel, bool reader);
    ~ShmQueue();
    ShmQueue(const ShmQueue&) = delete;
    ShmQueue& operator=(const ShmQueue&) = delete;

    // A timed-out write does not publish anything or discard an older frame.
    bool Write(const char* data, size_t size, const MessageInfo& info);
    uint64_t Published() const;
    bool Read(std::string* data, MessageInfo* info, uint64_t* position = nullptr);

 private:
    friend class ZeroCopyTransmitter;
    friend class WritableLoan;
    friend class ReadableLoan;
    friend class ShmDispatcher;

    static std::shared_ptr<ShmQueue> OpenLoaned(uint64_t host, uint64_t channel, bool reader);
    static std::unique_ptr<ShmQueue> OpenImpl(uint64_t host, uint64_t channel,
                                              bool reader, bool loaned);
    // Serialize with Read/Take. Pinned loans have already been issued.
    bool HasUnread() const { return issued_ != Published(); }
    uint8_t* Reserve(size_t size);
    bool Commit(size_t size, const MessageInfo& info);
    void ReleaseWriter();
    std::shared_ptr<const ReadableLoan> Take(MessageInfo* info);
    void ReleaseRead(uint64_t pos);

    struct Control;
    ShmQueue() = default;
    bool Register(bool reader, uint64_t owner, size_t bytes);
    bool Attach(int id);
    bool Grow(size_t size);
    bool HasSpace(uint64_t pos, bool growing);
    char* Block(uint64_t pos);
    bool Prepare(uint64_t pos, size_t size, bool* retry);

    std::string name_;
    int fd_ = -1;
    Control* control_ = nullptr;
    int reader_ = -1;
    int mapped_id_ = -1;
    char* mapping_ = nullptr;
    ShmConf conf_;

    // Process-local state. The shared cursor always points at the oldest
    // unreturned slot, while the dispatcher can continue issuing newer loans.
    std::atomic<bool> writer_busy_{false};
    std::mutex read_mutex_;
    uint64_t issued_ = 0;
    std::vector<bool> pinned_;
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
