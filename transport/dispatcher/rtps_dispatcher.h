#ifndef CMW_TRANSPORT_DISPATCHER_RTPS_DISPATCHER_H_
#define CMW_TRANSPORT_DISPATCHER_RTPS_DISPATCHER_H_


#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <cmw/common/macros.h>
#include <cmw/transport/dispatcher/dispatcher.h>
#include <cmw/transport/rtps/attributes_filler.h>
#include <cmw/transport/rtps/participant.h>
#include <cmw/transport/rtps/rea_listener.h>
#include <fastrtps/rtps/rtps_fwd.h>
#include <cmw/serialize/data_stream.h>

namespace hnu    {
namespace cmw   {
namespace transport {

struct Reader {
    eprosima::fastrtps::rtps::RTPSReader* reader = nullptr;
    std::unique_ptr<eprosima::fastrtps::rtps::ReaderHistory> mp_history;
    RealistenerPtr reader_listener;
    std::shared_ptr<ListenerHandler<std::string>> listeners;
    ReliabilityKind_t reliability = BEST_EFFORT;
    DurabilityKind_t durability = VOLATILE;
};

class RtpsDispatcher;
using RtpsDispatcherPtr = RtpsDispatcher*;

class RtpsDispatcher : public Dispatcher {

public:
    virtual ~RtpsDispatcher();

    void Shutdown() override;
    bool HasChannel(uint64_t channel_id) override;

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr,
                     const MessageListener<MessageT>& listener);

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr,
                     const RoleAttributes& opposite_attr,
                     const MessageListener<MessageT>& listener);

    template <typename MessageT>
    void RemoveListener(const RoleAttributes& self) {
        RemoveReader(self, nullptr);
    }

    template <typename MessageT>
    void RemoveListener(const RoleAttributes& self, const RoleAttributes& opposite) {
        RemoveReader(self, &opposite);
    }

    void set_participant(const ParticipantPtr& participant) {
        std::lock_guard<std::mutex> lock(readers_mutex_);
        if (!is_shutdown_.load()) participant_ = participant;
    }
private:
    bool AddReader(const RoleAttributes& self_attr,
                   const MessageListener<std::string>& listener,
                   const RoleAttributes* opposite_attr = nullptr);
    void RemoveReader(const RoleAttributes& self, const RoleAttributes* opposite);
    void DrainRetired();

    template <typename MessageT>
    static MessageListener<std::string> Decode(const MessageListener<MessageT>& listener) {
        return [listener](const std::shared_ptr<std::string>& bytes, const MessageInfo& info) {
            auto msg = std::make_shared<MessageT>();
            serialize::DataStream stream(*bytes);
            if (stream.read(*msg)) {
                listener(msg, info);
            }
        };
    }
    std::unordered_map<uint64_t , Reader> readers_;
    std::mutex readers_mutex_;
    ParticipantPtr participant_;
    // Only a receiver closed from a DDS callback needs a separate remover.
    std::deque<Reader> retired_;
    std::condition_variable retired_ready_;
    std::thread remover_;

    DECLARE_SINGLETON(RtpsDispatcher)

};


template <typename MessageT>
bool RtpsDispatcher::AddListener(const RoleAttributes& self_attr,
                                 const MessageListener<MessageT>& listener) {

    return AddReader(self_attr, Decode(listener));
}

template <typename MessageT>
bool RtpsDispatcher::AddListener(const RoleAttributes& self_attr,
                                 const RoleAttributes& opposite_attr,
                                 const MessageListener<MessageT>& listener) {
    return AddReader(self_attr, Decode(listener), &opposite_attr);
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
