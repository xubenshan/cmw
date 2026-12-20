#ifndef CMW_DATA_PENDING_QUEUE_H_
#define CMW_DATA_PENDING_QUEUE_H_

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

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
constexpr uint32_t DEFAULT_FANOUT_WAIT_CAPACITY = 8;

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
    uint64_t dropped_overload = 0;  // No room to defer a shared delivery.
    uint64_t blocked = 0;
    uint64_t high_watermark = 0;
    uint64_t pending = 0;
    uint64_t waiting = 0;

    uint64_t Dropped() const {
        return dropped_oldest + dropped_newest + dropped_timeout + dropped_shutdown + dropped_overload;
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
                          uint32_t block_timeout_ms = DEFAULT_BLOCK_TIMEOUT_MS,
                          uint32_t fanout_wait_capacity = DEFAULT_FANOUT_WAIT_CAPACITY)
        : capacity_(policy == OverflowPolicy::KEEP_LATEST && capacity ? 1 : capacity),
          policy_(policy), timeout_(block_timeout_ms), wait_capacity_(fanout_wait_capacity) {}

    ~PendingQueue() { Close(); }

    // Called only when the number of local subscribers changes. A new peer
    // must also free a dispatcher that is already blocked on a single reader.
    void SetShared(bool shared) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            shared_ = shared && wait_capacity_ != 0;
        }
        if (shared && wait_capacity_) space_.notify_all();
    }

    bool Push(const Message& msg) {
        Message evicted;  // Release user-owned objects and SHM loans outside the lock.
        std::vector<Message> expired;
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
                    const auto deadline = timeout_.count() ? Clock::now() + timeout_ :
                                                              Clock::time_point::max();
                    ++stats_.blocked;
                    ++stats_.waiting;
                    while (!shared_ && !closed_ && queue_.size() == capacity_ && !IsShutdown()) {
                        const auto now = Clock::now();
                        if (now >= deadline) break;
                        space_.wait_until(lock, std::min(deadline, now + std::chrono::milliseconds(20)));
                    }
                    if (closed_) return false;  // Close accounted for all waiters.
                    --stats_.waiting;
                    if (IsShutdown()) {
                        ++stats_.dropped_shutdown;
                        return false;
                    }
                    if (queue_.size() == capacity_) {
                        if (Clock::now() >= deadline) {
                            ++stats_.dropped_timeout;
                            return false;
                        }
                        Expire(expired);
                        return Defer(msg, deadline);
                    }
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
        std::vector<Message> expired;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (queue_.empty()) return false;
            next = std::move(queue_.front());
            queue_.pop_front();
            ++stats_.dequeued;
            // Promote under the same lock so a newer producer cannot jump
            // ahead of a deferred frame. The consumer already drains READY.
            if (!deferred_.empty()) {
                Expire(expired);
                if (!deferred_.empty()) {
                    queue_.push_back(std::move(deferred_.front().message));
                    deferred_.pop_front();
                    --stats_.waiting;
                    ++stats_.enqueued;
                }
            }
            stats_.pending = queue_.size();
            signal = stats_.waiting != 0 && stats_.pending < capacity_;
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
        std::deque<Deferred> cancelled;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) return;
            closed_ = true;
            // The shared RTPS reader can still hold a dispatch snapshot. Settle
            // all outstanding attempts here so the final counters are stable.
            stats_.dropped_shutdown += stats_.pending + stats_.waiting;
            stats_.pending = stats_.waiting = 0;
            queue_.swap(retired);
            deferred_.swap(cancelled);
        }
        space_.notify_all();
        timer_.notify_one();
        if (expiry_.joinable()) expiry_.join();
    }

 private:
    using Clock = std::chrono::steady_clock;
    struct Deferred {
        Message message;
        Clock::time_point deadline;
    };

    // Only a BLOCK subscription sharing a dispatcher can reach this path.
    // A single outstanding deadline worker is sufficient for the whole FIFO.
    bool Defer(const Message& msg, Clock::time_point deadline) {
        if (deferred_.size() >= wait_capacity_) {
            ++stats_.dropped_overload;
            return false;
        }
        if (timeout_.count() && !expiry_.joinable()) {
            try {
                expiry_ = std::thread(&PendingQueue::ExpireLoop, this);
            } catch (const std::system_error&) {
                ++stats_.dropped_overload;
                return false;
            }
        }
        // Normally arrival order is also deadline order. A producer that
        // began waiting before a second reader joined keeps its old deadline.
        auto pos = deferred_.end();
        while (pos != deferred_.begin() && (pos - 1)->deadline > deadline) --pos;
        const bool earliest = pos == deferred_.begin();
        deferred_.insert(pos, Deferred{msg, deadline});
        ++stats_.waiting;
        if (earliest && timeout_.count()) timer_.notify_one();
        return true;
    }

    void Expire(std::vector<Message>& retired) {
        const auto now = Clock::now();
        while (!deferred_.empty() && deferred_.front().deadline <= now) {
            retired.push_back(std::move(deferred_.front().message));
            deferred_.pop_front();
            --stats_.waiting;
            ++stats_.dropped_timeout;
        }
    }

    void ExpireLoop() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!closed_) {
            if (deferred_.empty()) {
                timer_.wait(lock);
                continue;
            }
            const auto deadline = deferred_.front().deadline;
            if (timer_.wait_until(lock, deadline) == std::cv_status::timeout) {
                std::vector<Message> retired;
                Expire(retired);
                lock.unlock();
                retired.clear();
                lock.lock();
            }
        }
    }

    const uint32_t capacity_;
    const OverflowPolicy policy_;
    const std::chrono::milliseconds timeout_;
    const uint32_t wait_capacity_;
    mutable std::mutex mutex_;
    bool shared_ = false;
    std::deque<Deferred> deferred_;
    std::thread expiry_;
    std::condition_variable timer_;
    std::condition_variable space_;
    std::deque<Message> queue_;
    PendingQueueStats stats_;
    bool closed_ = false;
};

}  // namespace data
}  // namespace cmw
}  // namespace hnu
#endif
