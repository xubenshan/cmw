#include <cmw/transport/dispatcher/shm_dispatcher.h>

#include <algorithm>
#include <chrono>
#include <system_error>
#include <utility>
#include <vector>

#include <cmw/common/global_data.h>
#include <cmw/common/util.h>

namespace hnu {
namespace cmw {
namespace transport {
namespace {

// Two callbacks can unsubscribe one another or request shutdown concurrently.
// Only external callers can safely wait for a worker to finish.
thread_local bool on_shm_worker = false;

}  // namespace

struct ShmDispatcher::Channel {
    struct Subscription {
        uint64_t id;
        bool targeted;
        uint64_t sender;
        uint64_t start;
        Callback callback;
        bool active = true;

        bool Matches(uint64_t key, const RoleAttributes* opposite) const {
            return id == key && targeted == (opposite != nullptr) &&
                   (!targeted || sender == opposite->id);
        }
    };
    using Listener = std::shared_ptr<Subscription>;

    Channel(uint64_t channel, Mode kind, std::shared_ptr<ShmQueue> reader)
        : id(channel), mode(kind), queue(std::move(reader)) {}

    const uint64_t id;
    const Mode mode;
    std::shared_ptr<ShmQueue> queue;
    // Reopening the last subscription inside its callback creates a new
    // reader immediately, but must not let two generations deliver in parallel.
    std::weak_ptr<Channel> predecessor;
    std::thread worker;
    std::mutex mutex;
    std::condition_variable wake, idle;
    std::vector<Listener> listeners;
    Subscription* running = nullptr;
    bool scheduled = false;
    bool stopping = false;
    bool finished = false;

    // Coalesce notifications, never samples. The existing bounded SHM ring
    // holds the backlog. Only inspect the local cursor after the worker has
    // handed it back by clearing scheduled under the channel mutex.
    void Poll() {
        if (!stopping && !scheduled && predecessor.expired() && queue->HasUnread()) {
            scheduled = true;
            wake.notify_one();
        }
    }

    bool Read(Frame* frame, MessageInfo* info) {
        if (mode == Mode::Serialized) {
            return queue->Read(&frame->bytes, info, &frame->position);
        }
        frame->loan = queue->Take(info);
        if (!frame->loan) return false;
        frame->position = frame->loan->position_;
        return true;
    }

    void Run() {
        on_shm_worker = true;
        std::vector<Listener> snapshot;
        for (;;) {
            {
                std::unique_lock<std::mutex> lock(mutex);
                wake.wait(lock, [this] { return scheduled || stopping; });
                if (stopping) break;
            }
            Frame frame;
            MessageInfo info;
            if (!Read(&frame, &info)) {
                std::lock_guard<std::mutex> lock(mutex);
                scheduled = false;
                continue;
            }
            info.set_channel_id(id);
            {
                std::lock_guard<std::mutex> lock(mutex);
                snapshot = listeners;
            }
            for (const auto& sub : snapshot) {
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (stopping) break;
                    if (!sub->active || frame.position < sub->start ||
                        (sub->targeted && sub->sender != info.sender_id().HashValue())) continue;
                    running = sub.get();
                }
                try {
                    sub->callback(frame, info);
                } catch (const std::exception& error) {
                    AERROR << "SHM callback on " << id << " threw: " << error.what();
                } catch (...) {
                    AERROR << "SHM callback on " << id << " threw an unknown exception";
                }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    running = nullptr;
                    idle.notify_all();
                }
            }
            // Release callback captures and the frame (including its loan)
            // outside the locks, before taking the next sample or waiting.
            snapshot.clear();
        }

        {
            std::lock_guard<std::mutex> lock(mutex);
            listeners.swap(snapshot);
        }
        snapshot.clear();
        queue.reset();
        std::lock_guard<std::mutex> lock(mutex);
        finished = true;
        idle.notify_all();
    }
};

ShmDispatcher::ShmDispatcher()
    : host_id_(common::Hash(common::GlobalData::Instance()->HostIp())),
      thread_(&ShmDispatcher::ThreadFunc, this) {}

ShmDispatcher::~ShmDispatcher() { Shutdown(); }

ShmDispatcher::ChannelPtr ShmDispatcher::Find(uint64_t channel, Mode mode) {
    for (const auto& entry : channels_) {
        if (entry->id == channel && entry->mode == mode && !entry->stopping) return entry;
    }
    return nullptr;
}

bool ShmDispatcher::HasChannel(uint64_t channel_id) {
    std::lock_guard<std::mutex> lock(registry_mutex_);
    return Find(channel_id, Mode::Serialized) || Find(channel_id, Mode::Loaned);
}

bool ShmDispatcher::HasReceiver(const RoleAttributes& self) {
    std::lock_guard<std::mutex> lock(registry_mutex_);
    auto entry = Find(self.channel_id, Mode::Serialized);
    if (!entry) return false;
    std::lock_guard<std::mutex> channel_lock(entry->mutex);
    return std::any_of(entry->listeners.begin(), entry->listeners.end(), [&](const auto& sub) {
        return sub->Matches(self.id, nullptr);
    });
}

void ShmDispatcher::RemoveReceiver(const RoleAttributes& self) {
    Remove(self.channel_id, Mode::Serialized, self.id, nullptr, true);
}

bool ShmDispatcher::AddLoanListener(uint64_t channel, uint64_t id,
                                    LoanHandler::Listener listener) {
    return Add(channel, Mode::Loaned, id,
               [deliver = std::move(listener)](const Frame& frame, const MessageInfo& info) {
                   deliver(frame.loan, info);
               }, nullptr);
}

void ShmDispatcher::RemoveLoanListener(uint64_t channel, uint64_t id) {
    Remove(channel, Mode::Loaned, id, nullptr);
}

bool ShmDispatcher::Add(uint64_t channel, Mode mode, uint64_t id, Callback callback,
                        const RoleAttributes* opposite) {
    auto sub = std::make_shared<Channel::Subscription>(Channel::Subscription{
        id, opposite != nullptr, opposite ? opposite->id : 0, 0, std::move(callback)});
    std::shared_ptr<ShmQueue> reader;
    std::unique_lock<std::mutex> lock(registry_mutex_);
    if (is_shutdown_.load()) return false;
    auto entry = Find(channel, mode);
    if (!entry) {
        // Opening a reader may wait on an interprocess lock. Leave the
        // registry available to the poller and recheck after opening.
        lock.unlock();
        if (mode == Mode::Loaned) reader = ShmQueue::OpenLoaned(host_id_, channel, true);
        else reader = ShmQueue::Open(host_id_, channel, true);
        lock.lock();
        if (is_shutdown_.load()) return false;
        entry = Find(channel, mode);
    }
    if (entry) {
        std::lock_guard<std::mutex> channel_lock(entry->mutex);
        auto& listeners = entry->listeners;
        if (std::any_of(listeners.begin(), listeners.end(), [&](const auto& other) {
                return other->Matches(id, opposite);
            })) return false;
        // A late listener must skip both unread and already issued samples.
        sub->start = entry->queue->Published();
        // Keep the previous delivery order: broadcast first, then targeted.
        auto where = sub->targeted ? listeners.end() : std::find_if(
            listeners.begin(), listeners.end(), [](const auto& other) { return other->targeted; });
        listeners.insert(where, sub);
        return true;
    }
    if (!reader) return false;
    entry = std::make_shared<Channel>(channel, mode, reader);
    entry->listeners.push_back(sub);
    for (const auto& old : channels_) {
        if (old->id == channel && old->mode == mode) {
            std::lock_guard<std::mutex> channel_lock(old->mutex);
            if (old->running) entry->predecessor = old;
        }
    }
    channels_.push_back(entry);
    try {
        entry->worker = std::thread(&Channel::Run, entry.get());
    } catch (const std::system_error& error) {
        channels_.pop_back();
        AERROR << "Could not start SHM worker: " << error.what();
        return false;
    }
    wake_.notify_one();
    return true;
}

void ShmDispatcher::Remove(uint64_t channel, Mode mode, uint64_t id,
                           const RoleAttributes* opposite, bool all_senders) {
    // Keep removed callbacks alive until all locks have been released.
    std::vector<Channel::Listener> removed;
    std::unique_lock<std::mutex> lock(registry_mutex_);
    for (auto& item : channels_) {
        if (item->id != channel || item->mode != mode) continue;
        auto entry = item;
        std::unique_lock<std::mutex> channel_lock(entry->mutex);
        auto& listeners = entry->listeners;
        auto* running = entry->running;
        bool in_flight = false;
        auto end = std::remove_if(listeners.begin(), listeners.end(), [&](const auto& sub) {
            if (all_senders ? sub->id != id : !sub->Matches(id, opposite)) return false;
            if (running == sub.get()) in_flight = true;
            sub->active = false;
            removed.push_back(sub);
            return true;
        });
        if (end == listeners.end()) continue;
        listeners.erase(end, listeners.end());
        const bool last = listeners.empty();
        if (last) {
            entry->stopping = true;
            entry->wake.notify_one();
        }
        lock.unlock();
        if (!on_shm_worker) {
            entry->idle.wait(channel_lock, [&] {
                return last ? entry->finished : !in_flight || entry->running != running;
            });
        }
        return;
    }
}

void ShmDispatcher::ThreadFunc() {
    for (;;) {
        std::list<ChannelPtr> finished;
        {
            std::unique_lock<std::mutex> lock(registry_mutex_);
            wake_.wait(lock, [this] { return is_shutdown_.load() || !channels_.empty(); });
            if (channels_.empty()) return;
            for (auto it = channels_.begin(); it != channels_.end();) {
                auto current = it++;
                auto& entry = **current;
                std::lock_guard<std::mutex> channel_lock(entry.mutex);
                if (entry.finished) finished.splice(finished.end(), channels_, current);
                else entry.Poll();
            }
        }
        for (auto& entry : finished) entry->worker.join();
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
}

void ShmDispatcher::Shutdown() {
    {
        std::lock_guard<std::mutex> lock(registry_mutex_);
        if (!is_shutdown_.exchange(true)) {
            for (auto& entry : channels_) {
                std::lock_guard<std::mutex> channel_lock(entry->mutex);
                entry->stopping = true;
                entry->wake.notify_one();
            }
            wake_.notify_one();
        }
    }
    if (on_shm_worker) return;
    std::lock_guard<std::mutex> join(join_mutex_);
    if (thread_.joinable()) thread_.join();
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
