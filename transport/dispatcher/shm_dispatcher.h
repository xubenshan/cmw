#ifndef CMW_TRANSPORT_DISPATCHER_SHM_DISPATCHER_H_
#define CMW_TRANSPORT_DISPATCHER_SHM_DISPATCHER_H_

#include <condition_variable>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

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
    enum class Mode { Serialized, Loaned };
    struct Frame {
        std::string bytes;
        std::shared_ptr<const ReadableLoan> loan;
        uint64_t position = 0;
    };

    using Callback = std::function<void(const Frame&, const MessageInfo&)>;
    struct Channel;
    using ChannelPtr = std::shared_ptr<Channel>;

 public:
    using LoanHandler = ListenerHandler<const ReadableLoan>;

    ~ShmDispatcher() override;
    void Shutdown() override;
    bool HasChannel(uint64_t channel_id) override;
    bool HasReceiver(const RoleAttributes& self);
    void RemoveReceiver(const RoleAttributes& self);
    bool AddLoanListener(uint64_t channel, uint64_t id, LoanHandler::Listener listener);
    void RemoveLoanListener(uint64_t channel, uint64_t id);

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr,
                     const MessageListener<MessageT>& listener) {
        return Add(self_attr.channel_id, Mode::Serialized, self_attr.id, Decode(listener), nullptr);
    }

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr, const RoleAttributes& opposite_attr,
                     const MessageListener<MessageT>& listener) {
        return Add(self_attr.channel_id, Mode::Serialized, self_attr.id,
                   Decode(listener), &opposite_attr);
    }

    template <typename MessageT>
    void RemoveListener(const RoleAttributes& self) {
        Remove(self.channel_id, Mode::Serialized, self.id, nullptr);
    }

    template <typename MessageT>
    void RemoveListener(const RoleAttributes& self, const RoleAttributes& opposite) {
        Remove(self.channel_id, Mode::Serialized, self.id, &opposite);
    }

 private:
    template <typename MessageT>
    static Callback Decode(const MessageListener<MessageT>& listener) {
        return [listener](const Frame& frame, const MessageInfo& info) {
            serialize::DataStream stream(frame.bytes);
            auto msg = std::make_shared<MessageT>();
            if (!stream.read(*msg) || stream.remaining() != 0) {
                AWARN << "Invalid SHM message on channel " << info.channel_id();
                return;
            }
            listener(msg, info);
        };
    }

    bool Add(uint64_t channel, Mode mode, uint64_t id, Callback callback,
             const RoleAttributes* opposite);
    void Remove(uint64_t channel, Mode mode, uint64_t id, const RoleAttributes* opposite,
                bool all_senders = false);
    ChannelPtr Find(uint64_t channel, Mode mode);
    void ThreadFunc();

    uint64_t host_id_;
    // Lock order: registry, then channel. Never wait for a callback with
    // either lock held. The polling thread owns all worker joins.
    std::mutex registry_mutex_;
    std::list<ChannelPtr> channels_;
    std::condition_variable wake_;
    std::mutex join_mutex_;
    std::thread thread_;

    DECLARE_SINGLETON(ShmDispatcher)
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
