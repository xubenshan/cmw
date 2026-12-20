#ifndef CMW_DATA_DATA_NOTIFIER_H_
#define CMW_DATA_DATA_NOTIFIER_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include <cmw/common/log.h>
#include <cmw/common/macros.h>
#include <cmw/data/cache_buffer.h>
#include <cmw/time/time.h>
#include <cmw/base/atmoic_hash_map.h>

namespace hnu {
namespace cmw {
namespace data{

using hnu::cmw::Time;
using hnu::cmw::base::AtomicHashMap;


namespace detail {

// The map owns one stable slot per channel. AtomicHashMap::Set replaces and
// deletes an existing value, so only use Set for the initial insertion.
// Subsequent registrations publish a new immutable list in the same slot.
template <typename T>
class ChannelRegistry {
 public:
    using Entries = std::vector<std::weak_ptr<T>>;
    using Snapshot = std::shared_ptr<const Entries>;

    void Add(uint64_t channel, const std::shared_ptr<T>& target) {
        std::lock_guard<std::mutex> lock(registration_mutex_);
        Snapshot* slot = nullptr;
        auto next = std::make_shared<Entries>();
        if (channels_.Get(channel, &slot)) {
            const auto current = std::atomic_load(slot);
            next->reserve(current->size() + 1);
            for (const auto& entry : *current) {
                if (!entry.expired()) next->push_back(entry);
            }
        }
        next->push_back(target);
        Snapshot snapshot = std::move(next);
        if (slot) std::atomic_store(slot, std::move(snapshot));
        else channels_.Set(channel, std::move(snapshot));
    }

    Snapshot Get(uint64_t channel) {
        Snapshot* slot = nullptr;
        return channels_.Get(channel, &slot) ? std::atomic_load(slot) : nullptr;
    }

 private:
    std::mutex registration_mutex_;
    AtomicHashMap<uint64_t, Snapshot> channels_;
};

}  // namespace detail

struct Notifier {
    // Keep the existing callback assignment and invocation syntax. Take a
    // shared snapshot so replacing a callable cannot invalidate an active call.
    class Callback {
     public:
        using Function = std::function<void()>;

        Callback& operator=(Function function) {
            auto next = function ? std::make_shared<const Function>(std::move(function)) : nullptr;
            std::shared_ptr<const Function> wake;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                current_.swap(next);
                if (current_ && pending_) {
                    pending_ = false;
                    wake = current_;
                }
            }
            if (wake) (*wake)();
            return *this;
        }

        explicit operator bool() const {
            std::lock_guard<std::mutex> lock(mutex_);
            return static_cast<bool>(current_);
        }

        void operator()() const {
            std::shared_ptr<const Function> invoke;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                invoke = current_;
                // The visitor can see a frame before CreateTask installs its
                // callback. One wakeup is enough to drain the pending queue.
                if (!invoke) pending_ = true;
            }
            if (invoke) (*invoke)();
        }

     private:
        mutable std::mutex mutex_;
        mutable bool pending_ = false;
        std::shared_ptr<const Function> current_;
    };

    Callback callback;
};

class DataNotifier{
 public:
    using NotifyVector = std::vector<std::shared_ptr<Notifier>>;
    ~DataNotifier() {}

    void AddNotifier(uint64_t channel_id,
                     const std::shared_ptr<Notifier>& notifier);
    bool Notify(const uint64_t channel_id);
 private:
    detail::ChannelRegistry<Notifier> notifiers_;

    DECLARE_SINGLETON(DataNotifier);
};

inline DataNotifier::DataNotifier() {}

inline void DataNotifier::AddNotifier(uint64_t channel_id,
                     const std::shared_ptr<Notifier>& notifier){
    notifiers_.Add(channel_id, notifier);
}

inline bool DataNotifier::Notify(const uint64_t channel_id) {
    const auto snapshot = notifiers_.Get(channel_id);
    if (!snapshot) return false;
    for (const auto& entry : *snapshot) {
        if (auto notifier = entry.lock()) notifier->callback();
    }
    return true;
}

}
}
}


#endif
