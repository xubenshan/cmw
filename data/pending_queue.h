#ifndef CMW_DATA_PENDING_QUEUE_H_
#define CMW_DATA_PENDING_QUEUE_H_

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <utility>

#include <cmw/data/data_visitor_base.h>
#include <cmw/state.h>

namespace hnu {
namespace cmw {

// Local to a subscriber. This does not change the wire QoS or Observe history.
enum class OverflowPolicy {
    DROP_OLDEST,  // Replace the oldest pending sample when full.
    DROP_NEWEST,  // Reject the incoming sample when full.
    KEEP_LATEST,  // Always coalesce pending samples into one.
    BLOCK         // Wait for space, shutdown, or the configured deadline.
};

constexpr uint32_t DEFAULT_BLOCK_TIMEOUT_MS = 100;

struct PendingQueueStats {
    // A snapshot satisfies received == dequeued + pending + waiting + Dropped().
    // Dequeued includes any sample being processed by the user callback.
    uint64_t received = 0;
    uint64_t enqueued = 0;
    uint64_t dequeued = 0;
    uint64_t dropped_oldest = 0;
    uint64_t dropped_newest = 0;
    uint64_t dropped_timeout = 0;
    uint64_t dropped_shutdown = 0;
    uint64_t blocked = 0;
    uint64_t high_watermark = 0;
    uint64_t pending = 0;
    uint64_t waiting = 0;

    uint64_t Dropped() const {
        return dropped_oldest + dropped_newest + dropped_timeout + dropped_shutdown;
    }
};

namespace data {

// A single subscription's handoff to the scheduler. Removing a sample from
// this queue releases the queue's reference even for a zero-copy loan.
template <typename T>
class PendingQueue : public DataVisitorBase {
 public:
    using Message = std::shared_ptr<T>;

    explicit PendingQueue(uint32_t capacity, OverflowPolicy policy = OverflowPolicy::DROP_OLDEST,
                          uint32_t block_timeout_ms = DEFAULT_BLOCK_TIMEOUT_MS)
        : capacity_(policy == OverflowPolicy::KEEP_LATEST && capacity ? 1 : capacity),
          policy_(policy), timeout_(block_timeout_ms) {}

    bool Push(const Message& msg) {
        Message evicted;  // Release user-owned objects and SHM loans outside the lock.
        bool wake = false;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (closed_ || !capacity_ || IsShutdown()) return false;
            ++stats_.received;
            if (queue_.size() == capacity_) {
                if (policy_ == OverflowPolicy::DROP_NEWEST) {
                    ++stats_.dropped_newest;
                    return false;
                }
                if (policy_ == OverflowPolicy::BLOCK) {
                    if (!WaitForSpace(lock)) return false;
                } else {
                    evicted = std::move(queue_.front());
                    queue_.pop_front();
                    ++stats_.dropped_oldest;
                }
            }
            // A successful fetch yields READY. One wakeup drains the backlog.
            wake = stats_.pending == 0;
            queue_.push_back(msg);
            ++stats_.enqueued;
            stats_.pending = queue_.size();
            stats_.high_watermark = std::max(stats_.high_watermark, stats_.pending);
        }
        if (wake) notifier_->callback();
        return true;
    }

    bool TryFetch(Message& msg) {
        bool signal = false;
        Message next;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (queue_.empty()) return false;
            next = std::move(queue_.front());
            queue_.pop_front();
            ++stats_.dequeued;
            stats_.pending = queue_.size();
            signal = stats_.waiting != 0;
        }
        if (signal) space_.notify_one();
        msg = std::move(next);
        return true;
    }

    PendingQueueStats Stats() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return stats_;
    }

    void Close() {
        std::deque<Message> retired;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) return;
            closed_ = true;
            // The shared RTPS reader can still hold a dispatch snapshot. Settle
            // all outstanding attempts here so the final counters are stable.
            stats_.dropped_shutdown += stats_.pending + stats_.waiting;
            stats_.pending = stats_.waiting = 0;
            queue_.swap(retired);
        }
        space_.notify_all();
    }

 private:
    bool WaitForSpace(std::unique_lock<std::mutex>& lock) {
        using Clock = std::chrono::steady_clock;
        const auto deadline = timeout_.count() ? Clock::now() + timeout_ : Clock::time_point::max();
        ++stats_.waiting;
        ++stats_.blocked;
        // Clear() can stop the scheduler with subscribers still alive. Check
        // the process state even on an unbounded wait. Close wakes immediately.
        while (!closed_ && queue_.size() == capacity_ && !IsShutdown()) {
            const auto now = Clock::now();
            if (now >= deadline) break;
            space_.wait_until(lock, std::min(deadline, now + std::chrono::milliseconds(20)));
        }
        if (closed_) return false;  // Close already accounted for this waiter.
        --stats_.waiting;
        if (IsShutdown()) {
            ++stats_.dropped_shutdown;
            return false;
        }
        if (queue_.size() < capacity_) return true;
        ++stats_.dropped_timeout;
        return false;
    }

    const uint32_t capacity_;
    const OverflowPolicy policy_;
    const std::chrono::milliseconds timeout_;
    mutable std::mutex mutex_;
    std::condition_variable space_;
    std::deque<Message> queue_;
    PendingQueueStats stats_;
    bool closed_ = false;
};

}  // namespace data
}  // namespace cmw
}  // namespace hnu
#endif
