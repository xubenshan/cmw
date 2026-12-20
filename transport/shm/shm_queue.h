#ifndef CMW_TRANSPORT_SHM_SHM_QUEUE_H_
#define CMW_TRANSPORT_SHM_SHM_QUEUE_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include <cmw/transport/message/message_info.h>
#include <cmw/transport/shm/shm_conf.h>

namespace hnu {
namespace cmw {
namespace transport {

// One endpoint per handle. A dispatcher shares one reader across its local
// listeners. Calls on a single handle must be serialized by its owner.
class ShmQueue {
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
    struct Control;
    ShmQueue() = default;
    bool Register(bool reader, uint64_t owner, size_t bytes);
    bool Attach(int id);
    bool Grow(size_t size);
    bool HasSpace(uint64_t pos, bool growing);

    std::string name_;
    int fd_ = -1;
    Control* control_ = nullptr;
    int reader_ = -1;
    int mapped_id_ = -1;
    char* mapping_ = nullptr;
    ShmConf conf_;
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
