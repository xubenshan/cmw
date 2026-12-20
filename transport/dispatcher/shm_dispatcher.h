#ifndef CMW_TRANSPORT_DISPATCHER_SHM_DISPATCHER_H_
#define CMW_TRANSPORT_DISPATCHER_SHM_DISPATCHER_H_

#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>

#include <cmw/serialize/data_stream.h>
#include <cmw/transport/dispatcher/dispatcher.h>
#include <cmw/transport/shm/notifier_base.h>
#include <cmw/transport/shm/segment.h>

namespace hnu {
namespace cmw {
namespace transport {

class ShmDispatcher;
using ShmDispatcherPtr = ShmDispatcher*;

class ShmDispatcher : public Dispatcher {
 public:
    using SegmentContainer = std::unordered_map<uint64_t, SegmentPtr>;

    ~ShmDispatcher() override;
    void Shutdown() override;

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr,
                     const MessageListener<MessageT>& listener) {
        return AddReader(self_attr, Decode(listener), nullptr);
    }

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr, const RoleAttributes& opposite_attr,
                     const MessageListener<MessageT>& listener) {
        return AddReader(self_attr, Decode(listener), &opposite_attr);
    }

    template <typename MessageT, typename... Args>
    void RemoveListener(const RoleAttributes& self_attr, const Args&... opposite) {
        // Wait for an in-flight delivery before releasing the receiver's state.
        std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
        Dispatcher::RemoveListener<ReadableBlock>(self_attr, opposite...);
    }

 private:
    template <typename MessageT>
    static MessageListener<ReadableBlock> Decode(const MessageListener<MessageT>& listener) {
        return [listener](const std::shared_ptr<ReadableBlock>& rb, const MessageInfo& info) {
            serialize::DataStream stream(reinterpret_cast<const char*>(rb->buf),
                                         rb->block->msg_size());
            auto msg = std::make_shared<MessageT>();
            if (!stream.read(*msg) || stream.remaining() != 0) {
                AWARN << "Invalid SHM message on channel " << info.channel_id();
                return;
            }
            listener(msg, info);
        };
    }

    bool AddReader(const RoleAttributes& self_attr, const MessageListener<ReadableBlock>& listener,
                   const RoleAttributes* opposite_attr);
    void ReadMessage(uint64_t channel_id, uint32_t block_index);
    void ThreadFunc();

    uint64_t host_id_;
    SegmentContainer segments_;
    // Listener callbacks may create or disable a receiver on this same thread.
    std::recursive_mutex dispatch_mutex_;
    std::thread thread_;
    NotifierPtr notifier_;

    DECLARE_SINGLETON(ShmDispatcher)
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
