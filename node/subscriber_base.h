


#ifndef CMW_NODE_SUBSCRIBER_BASE_H_
#define CMW_NODE_SUBSCRIBER_BASE_H_

#include <atomic>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>


#include <cmw/node/transport_mode.h>
#include <cmw/common/macros.h>
#include <cmw/event/perf_event_cache.h>
#include <cmw/transport/transport.h>
#include <cmw/transport/receiver/receiver.h>
#include <cmw/data/data_dispatcher.h>

namespace hnu    {
namespace cmw   {

using namespace config;
class SubscriberBase
{
public:
    explicit SubscriberBase(const RoleAttributes& role_attr )
                : role_attr_(role_attr), init_(false) {
        role_attr_.transport_mode = ResolveTransportMode(role_attr.channel_name,
                                                          role_attr.transport_mode);
    }

    OptionalMode GetTransportMode() const { return role_attr_.transport_mode; }
    virtual ~SubscriberBase() {}

    virtual bool Init() = 0;

    virtual void Shutdown() = 0;

    /**
     * @brief Clear local data
     */
    virtual void ClearData() = 0;

    /**
     * @brief Get stored data
     */
    virtual void Observe() = 0;

    /**
     * @brief Query whether the Reader has data to be handled
     *
     * @return true if data container is empty
     * @return false if data container has data
     */
    virtual bool Empty() const = 0;   

    /**
     * @brief Query whether we have received data since last clear
     *
     * @return true if the reader has received data
     * @return false if the reader has not received data
     */
    virtual bool HasReceived() const = 0;

    /**
     * @brief Get time interval of since last receive message
     *
     * @return double seconds delay
     */
    virtual double GetDelaySec() const = 0;

    /**
     * @brief Get the value of pending queue size
     *
     * @return uint32_t result value
     */
    virtual uint32_t PendingQueueSize() const = 0;

    virtual OverflowPolicy GetOverflowPolicy() const = 0;
    virtual uint32_t GetBlockTimeoutMs() const = 0;
    virtual PendingQueueStats GetPendingQueueStats() const = 0;

    virtual bool HasPublisher() { return false; }

    virtual void GetPublishers(std::vector<RoleAttributes>*) {}

    const std::string& GetChannelName() const {
        return role_attr_.channel_name;
    }

    uint64_t ChannelId() const { return role_attr_.channel_id; }

    const QosProfile& GetQosProfile() const {
        return role_attr_.qos_profile;
    }
    
    bool IsInit() const { return init_.load(); }
protected:

    RoleAttributes role_attr_;
    std::atomic<bool> init_;

};


template <typename MessageT>
class ReceiverManager{
    public:
        auto GetReceiver(const RoleAttributes& role_attr,
                         const std::shared_ptr<data::PendingQueue<MessageT>>& queue = nullptr) ->
                typename std::shared_ptr<transport::Receiver<MessageT>>;

        void ReleaseReceiver(transport::EndpointPtr& receiver) {
            // Serialize the last disconnect with opening another reader for
            // this topic. No other owner may inherit the old reader's QoS.
            std::lock_guard<std::mutex> lock(receiver_map_mutex_);
            auto it = receiver_map_.find(receiver->attributes().channel_name);
            receiver.reset();
            if (it != receiver_map_.end() && it->second.expired()) receiver_map_.erase(it);
        }

    private:
        // Subscribers own their receiver. The lookup table never extends
        // its lifetime beyond the last subscriber.
        std::unordered_map<std::string,
                           std::weak_ptr<transport::Receiver<MessageT>>> receiver_map_;
        std::mutex receiver_map_mutex_;
        DECLARE_SINGLETON(ReceiverManager<MessageT>)
};

template <typename MessageT>
ReceiverManager<MessageT>::ReceiverManager() {}

template <typename MessageT>
auto ReceiverManager<MessageT>::GetReceiver(
        const RoleAttributes& role_attr,
        const std::shared_ptr<data::PendingQueue<MessageT>>& queue) ->
                typename std::shared_ptr<transport::Receiver<MessageT>>{
    
    if (role_attr.transport_mode != RTPS) return nullptr;
    std::lock_guard<std::mutex> lg(receiver_map_mutex_);
    const std::string& channel_name = role_attr.channel_name;
    //确保一个channel只有一个receiver
    auto it = receiver_map_.find(channel_name);
    auto existing = it == receiver_map_.end() ? nullptr : it->second.lock();
    if (existing) {
        const auto& active = existing->attributes().qos_profile;
        transport::RtpsReaderAttributes current, requested;
        if (!transport::AttributesFiller::FillInReaderAttr(channel_name, active, &current) ||
            !transport::AttributesFiller::FillInReaderAttr(channel_name, role_attr.qos_profile, &requested) ||
            current.ratt.endpoint.reliabilityKind != requested.ratt.endpoint.reliabilityKind ||
            current.ratt.endpoint.durabilityKind != requested.ratt.endpoint.durabilityKind) {
            AERROR << "Conflicting QoS for shared RTPS reader on " << channel_name;
            return nullptr;
        }
        if (queue) data::DataDispatcher<MessageT>::Instance()->AddQueue(role_attr.channel_id, queue);
        return existing;
    }
    // Install the first queue before the RTPS reader can replay history.
    if (queue) data::DataDispatcher<MessageT>::Instance()->AddQueue(role_attr.channel_id, queue);
    auto receiver = transport::Transport::Instance()->CreateReceiver<MessageT>(
                    role_attr, [](const std::shared_ptr<MessageT>& msg,
                                  const transport::MessageInfo& msg_info,
                                  const RoleAttributes& subscriber_attr){
                            data::DataDispatcher<MessageT>::Instance()->Dispatch(
                                subscriber_attr.channel_id, msg);
                            }, RTPS);
    if (receiver) {
        receiver_map_[channel_name] = receiver;
    }
    return receiver;

}



}
}

#endif
