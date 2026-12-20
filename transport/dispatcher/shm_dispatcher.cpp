#include <cmw/transport/dispatcher/shm_dispatcher.h>

#include <chrono>
#include <vector>

#include <cmw/common/global_data.h>
#include <cmw/common/util.h>

namespace hnu {
namespace cmw {
namespace transport {

ShmDispatcher::ShmDispatcher()
    : host_id_(common::Hash(common::GlobalData::Instance()->HostIp())) {
    thread_ = std::thread(&ShmDispatcher::ThreadFunc, this);
}

ShmDispatcher::~ShmDispatcher() { Shutdown(); }

bool ShmDispatcher::AddReader(const RoleAttributes& self_attr,
                              MessageListener<Frame> listener,
                              const RoleAttributes* opposite_attr) {
    std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
    if (is_shutdown_.load()) return false;
    const auto channel = self_attr.channel_id;
    const auto it = queues_.find(channel);
    if (it == queues_.end()) {
        auto queue = ShmQueue::Open(host_id_, channel, true);
        if (!queue) return false;
        queues_.emplace(channel, std::move(queue));
        wake_.notify_one();
    } else {
        // Existing local listeners may still have a backlog. This listener
        // joins at the publication boundary, even for targeted subscriptions.
        const uint64_t start = it->second->Published();
        listener = [start, deliver = std::move(listener)](
                       const std::shared_ptr<Frame>& frame, const MessageInfo& info) {
            if (frame->position >= start) deliver(frame, info);
        };
    }
    if (opposite_attr) {
        Dispatcher::AddListener<Frame>(self_attr, *opposite_attr, listener);
    } else {
        Dispatcher::AddListener<Frame>(self_attr, listener);
    }
    return true;
}

bool ShmDispatcher::ReadMessage(uint64_t channel_id) {
    std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
    auto it = queues_.find(channel_id);
    if (it == queues_.end() || is_shutdown_.load()) return false;
    MessageInfo info;
    Frame frame;
    if (!it->second->Read(&frame.bytes, &info, &frame.position)) return false;
    info.set_channel_id(channel_id);
    ListenerHandlerBasePtr* base = nullptr;
    if (msg_listeners_.Get(channel_id, &base)) {
        auto handler = std::dynamic_pointer_cast<ListenerHandler<Frame>>(*base);
        if (handler) handler->Run(std::make_shared<Frame>(std::move(frame)), info);
    }
    return true;
}

void ShmDispatcher::ThreadFunc() {
    // Poll published cursors directly. A separate ring of block-index hints
    // can wrap independently of the data and cannot establish delivery order.
    std::vector<uint64_t> channels;
    while (!is_shutdown_.load()) {
        {
            std::unique_lock<std::recursive_mutex> lock(dispatch_mutex_);
            wake_.wait(lock, [this] { return is_shutdown_.load() || !queues_.empty(); });
            channels.clear();
            for (const auto& item : queues_) channels.push_back(item.first);
        }
        // One frame per channel per pass, even when a publisher never stops.
        bool received = false;
        for (auto channel : channels) {
            if (ReadMessage(channel)) received = true;
        }
        if (!received) std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
}

void ShmDispatcher::Shutdown() {
    {
        std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
        if (is_shutdown_.exchange(true)) return;
        wake_.notify_one();
    }
    if (thread_.joinable()) thread_.join();
    std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
    queues_.clear();
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
