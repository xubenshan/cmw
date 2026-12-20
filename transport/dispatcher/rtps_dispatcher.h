#ifndef CMW_TRANSPORT_DISPATCHER_RTPS_DISPATCHER_H_
#define CMW_TRANSPORT_DISPATCHER_RTPS_DISPATCHER_H_


#include <iostream>
#include <memory>
#include <mutex>
#include <string>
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
    ReliabilityKind_t reliability = BEST_EFFORT;
    DurabilityKind_t durability = VOLATILE;
};

class RtpsDispatcher;
using RtpsDispatcherPtr = RtpsDispatcher*;

class RtpsDispatcher : public Dispatcher {

public:
    virtual ~RtpsDispatcher();

    void Shutdown() override;

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr,
                     const MessageListener<MessageT>& listener);

    template <typename MessageT>
    bool AddListener(const RoleAttributes& self_attr,
                     const RoleAttributes& opposite_attr,
                     const MessageListener<MessageT>& listener);

    void set_participant(const ParticipantPtr& participant) {
        participant_ = participant;
  }
private:
    void OnMessage(uint64_t channel_id,
                   const std::shared_ptr<std::string>& msg_str,
                   const MessageInfo& msg_info);
    bool AddReader(const RoleAttributes& self_attr,
                   const MessageListener<std::string>& listener,
                   const RoleAttributes* opposite_attr = nullptr);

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
