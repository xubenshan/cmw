#include <cmw/node/node.h>
#include <cmw/common/global_data.h>
#include <cmw/time/time.h>

namespace hnu    {
namespace cmw   {


Node::Node(const std::string& node_name, const std::string& name_space)
        :node_name_(node_name), name_space_(name_space){
    node_channel_impl_.reset(new NodeChannelImpl(node_name));
}
Node::~Node() {}

const std::string& Node::Name() const { return node_name_; }

std::vector<std::shared_ptr<SubscriberBase>> Node::Subscribers() {
    std::lock_guard<std::mutex> lock(subscribers_mutex_);
    std::vector<std::shared_ptr<SubscriberBase>> result;
    for (const auto& entry : subscribers_) {
        if (entry.second) result.push_back(entry.second);
    }
    return result;
}

void Node::Observe() {
    for (auto& sub : Subscribers()) sub->Observe();
}

void Node::ClearData() {
    for (auto& sub : Subscribers()) sub->ClearData();
}

}
}
