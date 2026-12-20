#include <cmw/transport/dispatcher/rtps_dispatcher.h>
#include <cmw/transport/rtps/attributes_filler.h>
#include <fastrtps/rtps/RTPSDomain.h>
#include <fastrtps/rtps/reader/RTPSReader.h>
namespace hnu    {
namespace cmw   {
namespace transport {
namespace {

// Fast DDS owns the calling thread and can still be using its reader.
thread_local bool in_rtps_callback = false;
struct CallbackScope {
    bool previous = in_rtps_callback;
    CallbackScope() { in_rtps_callback = true; }
    ~CallbackScope() { in_rtps_callback = previous; }
};

}  // namespace

RtpsDispatcher::RtpsDispatcher() : participant_(nullptr) {}
RtpsDispatcher::~RtpsDispatcher() { Shutdown(); }

void RtpsDispatcher::Shutdown() {
    decltype(readers_) closing;
    {
        std::lock_guard<std::mutex> lock(readers_mutex_);
        if (is_shutdown_.exchange(true)) return;
        closing.swap(readers_);
    }
    retired_ready_.notify_one();
    if (remover_.joinable()) remover_.join();
    for (auto& item : closing) {
        RTPSDomain::removeRTPSReader(item.second.reader);
    }
    participant_.reset();
}

bool RtpsDispatcher::HasChannel(uint64_t channel_id) {
    std::lock_guard<std::mutex> lock(readers_mutex_);
    return readers_.count(channel_id) != 0;
}

bool RtpsDispatcher::AddReader(const RoleAttributes& self_attr,
                               const MessageListener<std::string>& listener,
                               const RoleAttributes* opposite_attr) {
    RtpsReaderAttributes attr;
    if (!AttributesFiller::FillInReaderAttr(self_attr.channel_name, self_attr.qos_profile, &attr)) {
        return false;
    }
    std::lock_guard<std::mutex> lock(readers_mutex_);
    if (is_shutdown_.load() || !participant_) {
        return false;
    }
    auto connect = [&](Reader& entry) {
        if (opposite_attr) {
            entry.listeners->Connect(self_attr.id, opposite_attr->id, listener);
        } else {
            entry.listeners->Connect(self_attr.id, listener);
        }
    };
    const auto& endpoint = attr.ratt.endpoint;
    auto it = readers_.find(self_attr.channel_id);
    if (it != readers_.end()) {
        // Never expose a rejected subscription to in-flight history replay.
        if (it->second.reliability != endpoint.reliabilityKind ||
            it->second.durability != endpoint.durabilityKind) {
            return false;
        }
        connect(it->second);
        return true;
    }
    auto* participant = participant_->fastrtps_participant();
    if (!participant) {
        return false;
    }
    Reader entry;
    entry.reliability = endpoint.reliabilityKind;
    entry.durability = endpoint.durabilityKind;
    // Bind to this reader generation, not a permanent channel registry. A
    // draining DDS reader must never dispatch into a reopened topic.
    entry.listeners = std::make_shared<ListenerHandler<std::string>>();
    entry.reader_listener = std::make_shared<ReaListener>(
        [this, listeners = entry.listeners](uint64_t, const std::shared_ptr<std::string>& bytes,
                                            const MessageInfo& info) {
            if (is_shutdown_.load()) return;
            CallbackScope scope;
            listeners->Run(bytes, info);
        }, self_attr.channel_name);
    entry.mp_history = std::make_unique<ReaderHistory>(attr.hatt);
    entry.reader = RTPSDomain::createRTPSReader(
        participant, attr.ratt, entry.mp_history.get(), entry.reader_listener.get());
    if (!entry.reader) {
        return false;
    }
    // A new transient-local reader may receive samples during registration.
    connect(entry);
    if (!participant->registerReader(entry.reader, attr.Tatt, attr.Rqos)) {
        RTPSDomain::removeRTPSReader(entry.reader);
        return false;
    }
    readers_.emplace(self_attr.channel_id, std::move(entry));
    return true;
}

void RtpsDispatcher::RemoveReader(const RoleAttributes& self, const RoleAttributes* opposite) {
    std::unique_lock<std::mutex> lock(readers_mutex_);
    auto it = readers_.find(self.channel_id);
    if (it == readers_.end()) return;
    auto& listeners = it->second.listeners;
    if (opposite) {
        listeners->Disconnect(self.id, opposite->id);
    } else {
        listeners->Disconnect(self.id);
    }
    if (!listeners->Empty()) return;

    // Keep the history and listener alive until Fast DDS releases the reader.
    // Neither wait for callbacks under the registry lock nor remove a reader
    // from inside its own callback.
    if (in_rtps_callback) {
        if (!remover_.joinable()) {
            remover_ = std::thread(&RtpsDispatcher::DrainRetired, this);
        }
        retired_.push_back(std::move(it->second));
        readers_.erase(it);
        retired_ready_.notify_one();
        return;
    }
    auto participant = participant_;
    auto closing = std::move(it->second);
    readers_.erase(it);
    lock.unlock();
    RTPSDomain::removeRTPSReader(closing.reader);
}

void RtpsDispatcher::DrainRetired() {
    std::unique_lock<std::mutex> lock(readers_mutex_);
    for (;;) {
        retired_ready_.wait(lock, [this] { return is_shutdown_.load() || !retired_.empty(); });
        if (retired_.empty()) return;
        auto closing = std::move(retired_.front());
        retired_.pop_front();
        lock.unlock();
        RTPSDomain::removeRTPSReader(closing.reader);
        lock.lock();
    }
}

}
}
}
