#ifndef CMW_TRANSPORT_DISPATCHER_SHM_DISPATCHER_H_
#define CMW_TRANSPORT_DISPATCHER_SHM_DISPATCHER_H_

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

#include <cmw/serialize/data_stream.h>
#include <cmw/transport/dispatcher/dispatcher.h>
#include <cmw/transport/shm/shm_queue.h>
#include <cmw/transport/shm/zero_copy.h>

namespace hnu {
namespace cmw {
namespace transport {

class ShmDispatcher;
using ShmDispatcherPtr = ShmDispatcher*;

class ShmDispatcher : public Dispatcher {
    struct Frame {
        std::string bytes;
        uint64_t position = 0;
    };

 public:
    using LoanHandler = ListenerHandler<const ReadableLoan>;

    ~ShmDispatcher() override;
    void Shutdown() override;
    bool AddLoanListener(uint64_t channel, uint64_t id, LoanHandler::Listener listener);
    void RemoveLoanListener(uint64_t channel, uint64_t id);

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
        Dispatcher::RemoveListener<Frame>(self_attr, opposite...);
        ListenerHandlerBasePtr* base = nullptr;
        if (msg_listeners_.Get(self_attr.channel_id, &base)) {
            auto handler = std::dynamic_pointer_cast<ListenerHandler<Frame>>(*base);
            if (handler && handler->Empty()) queues_.erase(self_attr.channel_id);
        }
    }

 private:
    template <typename MessageT>
    static MessageListener<Frame> Decode(const MessageListener<MessageT>& listener) {
        return [listener](const std::shared_ptr<Frame>& frame, const MessageInfo& info) {
            serialize::DataStream stream(frame->bytes);
            auto msg = std::make_shared<MessageT>();
            if (!stream.read(*msg) || stream.remaining() != 0) {
                AWARN << "Invalid SHM message on channel " << info.channel_id();
                return;
            }
            listener(msg, info);
        };
    }

    bool AddReader(const RoleAttributes& self_attr, MessageListener<Frame> listener,
                   const RoleAttributes* opposite_attr);
    bool ReadMessage(uint64_t channel_id);
    bool ReadLoan(uint64_t channel_id);
    void ThreadFunc();

    uint64_t host_id_;
    std::unordered_map<uint64_t, std::unique_ptr<ShmQueue>> queues_;
    struct LoanChannel {
        std::shared_ptr<ShmQueue> queue;
        std::shared_ptr<LoanHandler> handler;
    };
    std::unordered_map<uint64_t, LoanChannel> loan_channels_;
    // Listener callbacks may create or disable a receiver on this same thread.
    std::recursive_mutex dispatch_mutex_;
    std::thread thread_;
    std::condition_variable_any wake_;

    DECLARE_SINGLETON(ShmDispatcher)
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
