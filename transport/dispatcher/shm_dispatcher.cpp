#include <cmw/transport/dispatcher/shm_dispatcher.h>

#include <cstring>

#include <cmw/common/global_data.h>
#include <cmw/common/util.h>
#include <cmw/transport/shm/notifier_factory.h>
#include <cmw/transport/shm/segment_factory.h>

namespace hnu {
namespace cmw {
namespace transport {

ShmDispatcher::ShmDispatcher()
    : host_id_(common::Hash(common::GlobalData::Instance()->HostIp())),
      notifier_(NotifierFactory::CreateNotifier()) {
    thread_ = std::thread(&ShmDispatcher::ThreadFunc, this);
}

ShmDispatcher::~ShmDispatcher() { Shutdown(); }

bool ShmDispatcher::AddReader(const RoleAttributes& self_attr,
                              const MessageListener<ReadableBlock>& listener,
                              const RoleAttributes* opposite_attr) {
    std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
    if (is_shutdown_.load()) {
        return false;
    }
    const auto channel = self_attr.channel_id;
    if (segments_.count(channel) == 0) {
        segments_.emplace(channel, SegmentFactory::CreateSegment(channel));
    }
    if (opposite_attr) {
        Dispatcher::AddListener<ReadableBlock>(self_attr, *opposite_attr, listener);
    } else {
        Dispatcher::AddListener<ReadableBlock>(self_attr, listener);
    }
    return true;
}

void ShmDispatcher::ReadMessage(uint64_t channel_id, uint32_t block_index) {
    std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
    auto it = segments_.find(channel_id);
    if (it == segments_.end() || is_shutdown_.load()) {
        return;
    }
    const auto& segment = it->second;
    auto rb = std::make_shared<ReadableBlock>();
    rb->index = block_index;
    if (!segment->AcquireBlockToRead(rb.get())) {
        return;
    }
    struct ReadGuard {
        Segment& segment;
        const ReadableBlock& block;
        ~ReadGuard() { segment.ReleaseReadBlock(block); }
    } guard{*segment, *rb};

    if (rb->block->msg_size() == 0 || rb->block->msg_info_size() != MessageInfo::kSize) {
        AWARN << "Invalid SHM metadata on channel " << channel_id;
        return;
    }
    const auto* metadata = reinterpret_cast<const char*>(rb->buf) + rb->block->msg_size();
    Identity sender(false), spare(false);
    sender.set_data(metadata);
    spare.set_data(metadata + ID_SIZE);
    uint64_t sequence;
    std::memcpy(&sequence, metadata + 2 * ID_SIZE, sizeof(sequence));
    MessageInfo info(sender, sequence);
    info.set_spare_id(spare);
    info.set_channel_id(channel_id);

    ListenerHandlerBasePtr* base = nullptr;
    if (msg_listeners_.Get(channel_id, &base)) {
        auto handler = std::dynamic_pointer_cast<ListenerHandler<ReadableBlock>>(*base);
        if (handler) {
            handler->Run(rb, info);
        }
    }
}

void ShmDispatcher::ThreadFunc() {
    ReadableInfo info;
    while (!is_shutdown_.load()) {
        if (notifier_->Listen(100, &info) && info.host_id() == host_id_) {
            ReadMessage(info.channel_id(), info.block_index());
        }
    }
}

void ShmDispatcher::Shutdown() {
    if (is_shutdown_.exchange(true)) {
        return;
    }
    if (thread_.joinable()) {
        thread_.join();
    }
    std::lock_guard<std::recursive_mutex> lock(dispatch_mutex_);
    segments_.clear();
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
