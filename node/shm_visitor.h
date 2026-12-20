#ifndef CMW_NODE_SHM_VISITOR_H_
#define CMW_NODE_SHM_VISITOR_H_

#include <deque>
#include <memory>
#include <mutex>
#include <utility>

#include <cmw/data/data_visitor_base.h>

namespace hnu {
namespace cmw {

// Each SHM endpoint owns its queue. Never dispatch a loan through the RTPS
// channel cache, where even consumed entries can keep shared blocks pinned.
template <typename T>
class ShmVisitor : public data::DataVisitorBase {
 public:
    explicit ShmVisitor(size_t capacity) : capacity_(capacity) {}

    void Push(const std::shared_ptr<T>& msg) {
        std::shared_ptr<T> evicted;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!capacity_) return;
            if (queue_.size() == capacity_) {
                evicted = std::move(queue_.front());
                queue_.pop_front();
            }
            queue_.push_back(msg);
        }
        // Notification is installed by CreateTask before the receiver opens.
        notifier_->callback();
    }

    bool TryFetch(std::shared_ptr<T>& msg) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) return false;
        msg = std::move(queue_.front());
        queue_.pop_front();
        return true;
    }

 private:
    const size_t capacity_;
    std::mutex mutex_;
    std::deque<std::shared_ptr<T>> queue_;
};

}  // namespace cmw
}  // namespace hnu
#endif
