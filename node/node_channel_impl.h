#ifndef CMW_NODE_NODE_CHANNEL_IMPL_H_
#define CMW_NODE_NODE_CHANNEL_IMPL_H_

#include <memory>
#include <string>

#include <cmw/common/global_data.h>
#include <cmw/node/subscriber.h>
#include <cmw/node/publisher.h>

namespace hnu {
namespace cmw {

struct SubscriberConfig {
    SubscriberConfig() {
        qos_profile.depth = 1;
        qos_profile.mps = 0;
    }

    std::string channel_name;
    QosProfile qos_profile;
    // The pending queue and the history exposed by Observe are independent.
    uint32_t pending_queue_size = DEFAULT_PENDING_QUEUE_SIZE;
    OverflowPolicy overflow_policy = OverflowPolicy::DROP_OLDEST;
    // For BLOCK only. Zero waits until space is available or the queue closes.
    uint32_t block_timeout_ms = DEFAULT_BLOCK_TIMEOUT_MS;
    OptionalMode transport_mode = MODE_DEFAULT;
    // Only shared BLOCK readers defer delivery. At this bound reject the
    // incoming frame for this reader, leaving its peers free to make progress.
    // Set to zero to keep synchronous backpressure even with local peers.
    uint32_t fanout_wait_capacity = DEFAULT_FANOUT_WAIT_CAPACITY;

    RoleAttributes Attributes() const {
        RoleAttributes attr;
        attr.channel_name = channel_name;
        attr.qos_profile = qos_profile;
        attr.transport_mode = transport_mode;
        return attr;
    }
};

class NodeChannelImpl {
    friend class Node;
 public:
    explicit NodeChannelImpl(const std::string& node_name) {
        auto global = common::GlobalData::Instance();
        node_attr_.host_name = global->HostName();
        node_attr_.host_ip = global->HostIp();
        node_attr_.process_id = global->ProcessId();
        node_attr_.node_name = node_name;
        node_attr_.node_id = common::GlobalData::RegisterNode(node_name);
        node_manager_ = discovery::TopologyManager::Instance()->node_manager();
        node_manager_->Join(node_attr_, RoleType::ROLE_NODE);
    }

    virtual ~NodeChannelImpl() {
        node_manager_->Leave(node_attr_, RoleType::ROLE_NODE);
    }

    const std::string& NodeName() const { return node_attr_.node_name; }

 private:
    bool FillInAttr(RoleAttributes* attr, bool loaned) const {
        attr->transport_mode = ResolveTransportMode(attr->channel_name, attr->transport_mode);
        if (attr->channel_name.empty() || !SupportsTransportMode(attr->transport_mode, loaned)) {
            AERROR << "Invalid channel or incompatible transport mode " << attr->transport_mode
                   << " on " << attr->channel_name << ", loaned=" << loaned;
            return false;
        }
        attr->host_name = node_attr_.host_name;
        attr->host_ip = node_attr_.host_ip;
        attr->process_id = node_attr_.process_id;
        attr->node_name = node_attr_.node_name;
        attr->node_id = node_attr_.node_id;
        attr->channel_id = common::GlobalData::RegisterChannel(attr->channel_name);
        return true;
    }

    RoleAttributes node_attr_;
    std::shared_ptr<discovery::NodeManager> node_manager_;
};

}  // namespace cmw
}  // namespace hnu
#endif
