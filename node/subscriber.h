#ifndef CMW_NODE_SUBSCRIBER_H_
#define CMW_NODE_SUBSCRIBER_H_

#include <exception>
#include <functional>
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
                        uint32_t pending_queue_size = DEFAULT_PENDING_QUEUE_SIZE);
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
    bool Start(const CallbackFunc<MessageT>& func);
    std::shared_ptr<ShmVisitor<MessageT>> StartShmTask(const CallbackFunc<MessageT>& func);
    void StopTask(std::unique_lock<std::mutex>& lock);

    std::mutex lifecycle_mutex_;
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
                        uint32_t pending_queue_size)
                        : SubscriberBase(role_attr) ,
                          pending_queue_size_(pending_queue_size),
                          subscriber_func_(subscriber_func){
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


template <typename MessageT>
bool Subscriber<MessageT>::Start(const CallbackFunc<MessageT>& func) {
    if (role_attr_.transport_mode == RTPS) {
        auto visitor = std::make_shared<data::DataVisitor<MessageT>>(
            role_attr_.channel_id, pending_queue_size_);
        auto factory = croutine::CreateRoutineFactory<MessageT>(func, visitor);
        if (!scheduler::Instance()->CreateTask(factory, croutine_name_)) return false;
        receiver_ = ReceiverManager<MessageT>::Instance()->GetReceiver(role_attr_);
    } else {
        auto visitor = StartShmTask(func);
        if (!visitor) return false;
        receiver_ = transport::Transport::Instance()->CreateReceiver<MessageT>(
            role_attr_, [visitor](const std::shared_ptr<MessageT>& msg,
                                 const transport::MessageInfo&, const RoleAttributes&) {
                visitor->Push(msg);
            }, SHM);
    }
    return true;
}

// Keep the loan path entirely outside the serialization templates.
template <>
inline bool Subscriber<const transport::ReadableLoan>::Start(
        const CallbackFunc<const transport::ReadableLoan>& func) {
    auto visitor = StartShmTask(func);
    if (!visitor) return false;
    receiver_ = transport::Transport::Instance()->CreateZeroCopyReceiver(
        role_attr_, [visitor](const std::shared_ptr<const transport::ReadableLoan>& msg,
                             const transport::MessageInfo&, const RoleAttributes&) {
            visitor->Push(msg);
        });
    return true;
}

template <typename MessageT>
auto Subscriber<MessageT>::StartShmTask(const CallbackFunc<MessageT>& func)
        -> std::shared_ptr<ShmVisitor<MessageT>> {
    auto visitor = std::make_shared<ShmVisitor<MessageT>>(pending_queue_size_);
    auto factory = croutine::CreateSingleRoutineFactory<MessageT>(func, visitor);
    return scheduler::Instance()->CreateTask(factory, croutine_name_) ? visitor : nullptr;
}

template <typename MessageT>
bool Subscriber<MessageT>::Init() {
    std::unique_lock<std::mutex> lock(lifecycle_mutex_);
    if (init_) return true;
    if (transitioning_ || !pending_queue_size_ || (kLoaned && !subscriber_func_) ||
        !SupportsTransportMode(role_attr_.transport_mode, kLoaned)) {
        AERROR << "Invalid subscriber mode, callback or queue size on " << GetChannelName();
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
    if (!Start(func)) return false;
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
    if (receiver_) channel_manager_->Leave(role_attr_, RoleType::ROLE_READER);
    receiver_.reset();
    scheduler::Instance()->RemoveTask(croutine_name_);
    if (kLoaned) ClearData();
    lock.lock();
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
