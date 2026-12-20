#ifndef CMW_NODE_SUBSCRIBER_H_
#define CMW_NODE_SUBSCRIBER_H_

#include <algorithm>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <type_traits>
#include <vector>

#include <cmw/node/shm_visitor.h>
#include <cmw/node/subscriber_base.h>
#include <cmw/transport/transport.h>
#include <cmw/transport/receiver/receiver.h>
#include <cmw/discovery/specific_manager/manager.h>
#include <cmw/discovery/specific_manager/channel_manager.h>
#include <cmw/discovery/topology_manager.h>
#include <cmw/blocker/blocker.h>
#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/croutine/croutine_factory.h>

namespace hnu    {
namespace cmw   {


template <typename M0>
using CallbackFunc = std::function<void(const std::shared_ptr<M0>&)>;

const uint32_t DEFAULT_PENDING_QUEUE_SIZE = 1;

template <typename MessageT>
class Subscriber : public SubscriberBase {

public:
    using BlockerPtr = std::unique_ptr<blocker::Blocker<MessageT>>;
    using ReceiverPtr = std::shared_ptr<transport::Receiver<MessageT>>;
    using ChangeConnection = 
            typename discovery::Manager::ChangeConnection;
    using Iterator =
            typename std::list<std::shared_ptr<MessageT>>::const_iterator;

    explicit Subscriber(const RoleAttributes& role_attr,
                        const CallbackFunc<MessageT>& subscriber_func = nullptr,
                        uint32_t pending_queue_size = DEFAULT_PENDING_QUEUE_SIZE,
                        OverflowPolicy policy = OverflowPolicy::DROP_OLDEST,
                        uint32_t block_timeout_ms = DEFAULT_BLOCK_TIMEOUT_MS,
                        uint32_t fanout_wait_capacity = DEFAULT_FANOUT_WAIT_CAPACITY);
    virtual ~Subscriber();
    bool Init() override;
    void Shutdown() override;
    bool HasPublisher() override;
    void GetPublishers(std::vector<RoleAttributes>* publishers) override;

    /**
     * @brief Get All data that `Blocker` stores
     */
    void Observe() override;

    /**
     * @brief Clear `Blocker`'s data
     */
    void ClearData() override;

    /**
     * @brief Query whether we have received data since last clear
     *
     * @return true if the reader has received data
     * @return false if the reader has not received data
     */
    bool HasReceived() const override;

    /**
     * @brief Query whether the Reader has data to be handled
     *
     * @return true if blocker is empty
     * @return false if blocker has data
     */
    bool Empty() const override;

    /**
     * @brief Get pending_queue_size configuration
     *
     * @return uint32_t the value of pending queue size
     */
    uint32_t PendingQueueSize() const override;
    OverflowPolicy GetOverflowPolicy() const override { return policy_; }
    uint32_t GetBlockTimeoutMs() const override { return block_timeout_ms_; }
    PendingQueueStats GetPendingQueueStats() const override {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        return queue_ ? queue_->Stats() : final_stats_;
    }

    /**
     * @brief Get time interval of since last receive message
     *
     * @return double seconds delay
     */
    double GetDelaySec() const override;

    /**
     * @brief Push `msg` to Blocker's `PublishQueue`
     *
     * @param msg message ptr to be pushed
     */
    virtual void Enqueue(const std::shared_ptr<MessageT>& msg);

    /**
     * @brief Set Blocker's `PublishQueue`'s capacity to `depth`
     *
     * @param depth the value you  want to set
     */
    virtual void SetHistoryDepth(const uint32_t& depth);

    /**
     * @brief Get Blocker's `PublishQueue`'s capacity
     *
     * @return uint32_t depth of the history
     */
    virtual uint32_t GetHistoryDepth() const;

    /**
     * @brief Get the begin iterator of `ObserveQueue`, used to traverse
     *
     * @return Iterator begin iterator
     */
    virtual Iterator Begin() const { return blocker_->ObservedBegin(); }

    /**
     * @brief Get the end iterator of `ObserveQueue`, used to traverse
     *
     * @return Iterator begin iterator
     */
    virtual Iterator End() const { return blocker_->ObservedEnd(); }

    /**
     * @brief Get the latest message we `Observe`
     *
     * @return std::shared_ptr<MessageT> the latest message
     */
    virtual std::shared_ptr<MessageT> GetLatestObserved() const;

    /**
     * @brief Get the oldest message we `Observe`
     *
     * @return std::shared_ptr<MessageT> the oldest message
     */
    virtual std::shared_ptr<MessageT> GetOldestObserved() const;

protected:
    double latest_recv_time_sec_ = -1.0;
    double second_to_lastest_recv_time_sec_ = -1.0;
    uint32_t pending_queue_size_;

private:
    CallbackFunc<MessageT> subscriber_func_;
    static constexpr bool kLoaned =
        std::is_same<MessageT, const transport::ReadableLoan>::value;
    void OpenReceiver();
    const OverflowPolicy policy_;
    const uint32_t block_timeout_ms_;
    const uint32_t fanout_wait_capacity_;
    std::shared_ptr<data::PendingQueue<MessageT>> queue_;
    PendingQueueStats final_stats_;
    void StopTask(std::unique_lock<std::mutex>& lock);
    struct FanoutRegistry {
        std::mutex mutex;
        std::map<std::pair<uint64_t, OptionalMode>,
                 std::vector<std::weak_ptr<data::PendingQueue<MessageT>>>> groups;
    };
    // A global Node can outlive the function-local static during shutdown.
    std::shared_ptr<FanoutRegistry> fanout_;
    void UpdateFanout(bool joining);

    mutable std::mutex lifecycle_mutex_;
    bool transitioning_ = false;
    mutable std::mutex receive_mutex_;
    transport::EndpointPtr receiver_;
    std::string croutine_name_;

    BlockerPtr blocker_ = nullptr;

    discovery::ChannelManagerPtr channel_manager_ = nullptr;

};

template <typename MessageT>
Subscriber<MessageT>::Subscriber(const RoleAttributes& role_attr,
                        const CallbackFunc<MessageT>& subscriber_func,
                        uint32_t pending_queue_size, OverflowPolicy policy,
                        uint32_t block_timeout_ms, uint32_t fanout_wait_capacity)
                        : SubscriberBase(role_attr),
                          pending_queue_size_(pending_queue_size),
                          subscriber_func_(subscriber_func),
                          policy_(policy), block_timeout_ms_(block_timeout_ms),
                          fanout_wait_capacity_(fanout_wait_capacity) {
    // A retained loan pins a shared block and can prevent segment growth.
    blocker_.reset(new blocker::Blocker<MessageT>(blocker::BlockerAttr(
        kLoaned ? 0 : role_attr.qos_profile.depth, role_attr.channel_name)));
}

template <typename MessageT>
Subscriber<MessageT>::~Subscriber(){
    Shutdown();
}

template <typename MessageT>
void Subscriber<MessageT>::Enqueue(const std::shared_ptr<MessageT>& msg){
    std::lock_guard<std::mutex> lock(receive_mutex_);
    second_to_lastest_recv_time_sec_ = latest_recv_time_sec_;
    latest_recv_time_sec_ = Time::Now().ToSecond();
    blocker_->Publish(msg);
}

template <typename MessageT>
void Subscriber<MessageT>::Observe(){
    blocker_->Observe();
}


// Track actual local Node subscriptions, including a peer joining while
// the shared receiver is blocked. No registry lookup on the data path.
template <typename MessageT>
void Subscriber<MessageT>::UpdateFanout(bool joining) {
    if (joining) {
        static auto registry = std::make_shared<FanoutRegistry>();
        fanout_ = registry;
    }
    const auto key = std::make_pair(role_attr_.channel_id, role_attr_.transport_mode);
    std::lock_guard<std::mutex> lock(fanout_->mutex);
    auto& readers = fanout_->groups[key];
    if (joining) {
        readers.push_back(queue_);
    } else {
        readers.erase(std::remove_if(readers.begin(), readers.end(), [this](const auto& weak) {
            auto reader = weak.lock();
            return !reader || reader == queue_;
        }), readers.end());
    }
    if (readers.empty()) {
        fanout_->groups.erase(key);
    } else {
        for (auto& weak : readers) {
            if (auto reader = weak.lock()) reader->SetShared(readers.size() > 1);
        }
    }
}

template <typename MessageT>
void Subscriber<MessageT>::OpenReceiver() {
    if (role_attr_.transport_mode == RTPS) {
        receiver_ = ReceiverManager<MessageT>::Instance()->GetReceiver(role_attr_, queue_);
    } else {
        receiver_ = transport::Transport::Instance()->CreateReceiver<MessageT>(
            role_attr_, [queue = queue_](const std::shared_ptr<MessageT>& msg,
                                          const transport::MessageInfo&, const RoleAttributes&) {
                queue->Push(msg);
            }, SHM);
    }
}

// Keep the loan path entirely outside the serialization templates.
template <>
inline void Subscriber<const transport::ReadableLoan>::OpenReceiver() {
    receiver_ = transport::Transport::Instance()->CreateZeroCopyReceiver(
        role_attr_, [queue = queue_](const std::shared_ptr<const transport::ReadableLoan>& msg,
                                      const transport::MessageInfo&, const RoleAttributes&) {
            queue->Push(msg);
        });
}

template <typename MessageT>
bool Subscriber<MessageT>::Init() {
    std::unique_lock<std::mutex> lock(lifecycle_mutex_);
    if (init_) return true;
    if (transitioning_ || !pending_queue_size_ || (kLoaned && !subscriber_func_) ||
        (policy_ != OverflowPolicy::DROP_OLDEST && policy_ != OverflowPolicy::DROP_NEWEST &&
         policy_ != OverflowPolicy::KEEP_LATEST && policy_ != OverflowPolicy::BLOCK) ||
        !SupportsTransportMode(role_attr_.transport_mode, kLoaned)) {
        AERROR << "Invalid subscriber mode, callback or queue configuration on " << GetChannelName();
        return false;
    }
    croutine_name_ = role_attr_.node_name + "_" + role_attr_.channel_name;
    if (role_attr_.transport_mode == SHM) croutine_name_ += ":shm";
    if (kLoaned) croutine_name_ += ":shm_zero_copy";

    // A callback can close its subscription. Keep the callable in the task,
    // and do not dereference the subscriber after returning from user code.
    CallbackFunc<MessageT> func = [this, cb = subscriber_func_](
            const std::shared_ptr<MessageT>& msg) {
        Enqueue(msg);
        if (!cb) return;
        try {
            cb(msg);
        } catch (const std::exception& ex) {
            AERROR << "Subscriber callback threw: " << ex.what();
        } catch (...) {
            AERROR << "Subscriber callback threw an unknown exception";
        }
    };
    auto queue = std::make_shared<data::PendingQueue<MessageT>>(
        pending_queue_size_, policy_, block_timeout_ms_, fanout_wait_capacity_);
    auto factory = croutine::CreateSingleRoutineFactory<MessageT>(func, queue);
    if (!scheduler::Instance()->CreateTask(factory, croutine_name_)) return false;
    queue_ = std::move(queue);
    UpdateFanout(true);
    // RTPS registration can replay history synchronously. A callback must be
    // able to query its queue while the reader is being opened.
    transitioning_ = true;
    lock.unlock();
    OpenReceiver();
    lock.lock();
    transitioning_ = false;
    if (receiver_) {
        role_attr_.id = receiver_->id().HashValue();
        channel_manager_ = discovery::TopologyManager::Instance()->channel_manager();
        // Change listeners can re-enter GetPublishers during Join/Leave.
        transitioning_ = true;
        lock.unlock();
        const bool joined = channel_manager_->Join(role_attr_, RoleType::ROLE_READER);
        lock.lock();
        transitioning_ = false;
        if (joined) {
            init_ = true;
            return true;
        }
    }
    // Only a successfully created task belongs to this subscriber.
    StopTask(lock);
    return false;
}

template <typename MessageT>
void Subscriber<MessageT>::StopTask(std::unique_lock<std::mutex>& lock) {
    transitioning_ = true;
    lock.unlock();
    // Unblock producers before removing a receiver: SHM waits for its channel
    // worker, which may itself be waiting for this subscription to make space.
    queue_->Close();
    UpdateFanout(false);
    if (receiver_) channel_manager_->Leave(role_attr_, RoleType::ROLE_READER);
    if (receiver_ && role_attr_.transport_mode == RTPS) {
        ReceiverManager<MessageT>::Instance()->ReleaseReceiver(receiver_);
    } else {
        receiver_.reset();
    }
    scheduler::Instance()->RemoveTask(croutine_name_);
    if (kLoaned) ClearData();
    lock.lock();
    final_stats_ = queue_->Stats();
    queue_.reset();
    transitioning_ = false;
}

template <typename MessageT>
void Subscriber<MessageT>::Shutdown() {
    std::unique_lock<std::mutex> lock(lifecycle_mutex_);
    if (!init_.exchange(false)) return;
    StopTask(lock);
}

template <typename MessageT>
void Subscriber<MessageT>::GetPublishers(std::vector<RoleAttributes>* publishers) {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (init_ && publishers) channel_manager_->GetMatchingWriters(role_attr_, publishers);
}

template <typename MessageT>
bool Subscriber<MessageT>::HasPublisher() {
    std::vector<RoleAttributes> matches;
    GetPublishers(&matches);
    return !matches.empty();
}

template <typename MessageT>
bool Subscriber<MessageT>::HasReceived() const {
    std::lock_guard<std::mutex> lock(receive_mutex_);
    return latest_recv_time_sec_ >= 0;
}

template <typename MessageT>
bool Subscriber<MessageT>::Empty() const {
  return blocker_->IsObservedEmpty();
}


template <typename MessageT>
uint32_t Subscriber<MessageT>::PendingQueueSize() const {
  return pending_queue_size_;
}

template <typename MessageT>
double Subscriber<MessageT>::GetDelaySec() const {
    std::lock_guard<std::mutex> lock(receive_mutex_);
    if (latest_recv_time_sec_ < 0) {
        return -1.0;
    }   

    if(second_to_lastest_recv_time_sec_ < 0){
        return Time::Now().ToSecond() - latest_recv_time_sec_;
    }

    return std::max((Time::Now().ToSecond() - latest_recv_time_sec_),
                        (latest_recv_time_sec_ - second_to_lastest_recv_time_sec_));
}

template <typename MessageT>
void Subscriber<MessageT>::ClearData() {
    std::lock_guard<std::mutex> lock(receive_mutex_);
    latest_recv_time_sec_ = second_to_lastest_recv_time_sec_ = -1.0;
    blocker_->ClearPublished();
    blocker_->ClearObserved();
}

template <typename MessageT>
void Subscriber<MessageT>::SetHistoryDepth(const uint32_t& depth) {
  blocker_->set_capacity(depth);
}

template <typename MessageT>
uint32_t Subscriber<MessageT>::GetHistoryDepth() const {
  return static_cast<uint32_t>(blocker_->capacity());
}

template <typename MessageT>
std::shared_ptr<MessageT> Subscriber<MessageT>::GetLatestObserved() const {
  return blocker_->GetLatestObservedPtr();
}

template <typename MessageT>
std::shared_ptr<MessageT> Subscriber<MessageT>::GetOldestObserved() const {
  return blocker_->GetOldestObservedPtr();
}

using ZeroCopySubscriber = Subscriber<const transport::ReadableLoan>;
using ZeroCopyCallback = CallbackFunc<const transport::ReadableLoan>;

}
}

#endif
