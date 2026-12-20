#ifndef CMW_NODE_NODE_H_
#define CMW_NODE_NODE_H_

#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <cmw/node/node_channel_impl.h>

namespace hnu {
namespace cmw {

class Node {
 public:
    friend bool Init(const char*);
    friend std::unique_ptr<Node> CreateNode(const std::string&, const std::string&);
    virtual ~Node();

    const std::string& Name() const;

    template <typename T>
    std::shared_ptr<Publisher<T>> CreatePublisher(
            const std::string& channel, OptionalMode mode = MODE_DEFAULT) {
        RoleAttributes attr;
        attr.channel_name = channel;
        attr.transport_mode = mode;
        return CreatePublisher<T>(attr);
    }

    template <typename T>
    std::shared_ptr<Publisher<T>> CreatePublisher(RoleAttributes attr) {
        if (!node_channel_impl_->FillInAttr(
                &attr, std::is_same<T, transport::WritableLoan>::value)) return nullptr;
        auto pub = std::make_shared<Publisher<T>>(attr);
        return pub->Init() ? pub : nullptr;
    }

    template <typename T>
    std::shared_ptr<Subscriber<T>> CreateSubscriber(
            const std::string& channel, const CallbackFunc<T>& callback = nullptr,
            OptionalMode mode = MODE_DEFAULT) {
        RoleAttributes attr;
        attr.channel_name = channel;
        attr.transport_mode = mode;
        return CreateSubscriber<T>(attr, callback);
    }

    template <typename T>
    std::shared_ptr<Subscriber<T>> CreateSubscriber(
            const SubscriberConfig& options, const CallbackFunc<T>& callback = nullptr) {
        return AddSubscriber<T>(options.Attributes(), callback, options.pending_queue_size,
                                options.overflow_policy, options.block_timeout_ms, options.fanout_wait_capacity);
    }

    template <typename T>
    std::shared_ptr<Subscriber<T>> CreateSubscriber(
            const RoleAttributes& attr, const CallbackFunc<T>& callback = nullptr) {
        return AddSubscriber<T>(attr, callback, DEFAULT_PENDING_QUEUE_SIZE);
    }

    // These conveniences explicitly select SHM_ZERO_COPY. The generic
    // WritableLoan/const ReadableLoan overloads also support file selection.
    std::shared_ptr<ZeroCopyPublisher> CreateZeroCopyPublisher(const std::string& channel) {
        return CreatePublisher<transport::WritableLoan>(channel, SHM_ZERO_COPY);
    }

    std::shared_ptr<ZeroCopyPublisher> CreateZeroCopyPublisher(RoleAttributes attr) {
        if (attr.transport_mode == MODE_DEFAULT) attr.transport_mode = SHM_ZERO_COPY;
        return CreatePublisher<transport::WritableLoan>(attr);
    }

    std::shared_ptr<ZeroCopySubscriber> CreateZeroCopySubscriber(
            const std::string& channel, const ZeroCopyCallback& callback) {
        return CreateSubscriber<const transport::ReadableLoan>(channel, callback, SHM_ZERO_COPY);
    }

    std::shared_ptr<ZeroCopySubscriber> CreateZeroCopySubscriber(
            RoleAttributes attr, const ZeroCopyCallback& callback) {
        if (attr.transport_mode == MODE_DEFAULT) attr.transport_mode = SHM_ZERO_COPY;
        return CreateSubscriber<const transport::ReadableLoan>(attr, callback);
    }

    std::shared_ptr<ZeroCopySubscriber> CreateZeroCopySubscriber(
            const SubscriberConfig& options, const ZeroCopyCallback& callback) {
        auto attr = options.Attributes();
        if (attr.transport_mode == MODE_DEFAULT) attr.transport_mode = SHM_ZERO_COPY;
        return AddSubscriber<const transport::ReadableLoan>(
            attr, callback, options.pending_queue_size, options.overflow_policy,
            options.block_timeout_ms, options.fanout_wait_capacity);
    }

    void Observe();
    void ClearData();

    template <typename T>
    std::shared_ptr<Subscriber<T>> GetSubscriber(
            const std::string& channel, OptionalMode mode = MODE_DEFAULT) {
        const auto key = std::make_pair(channel, ResolveTransportMode(channel, mode));
        std::lock_guard<std::mutex> lock(subscribers_mutex_);
        auto it = subscribers_.find(key);
        if (it == subscribers_.end() || !it->second || !it->second->IsInit()) return nullptr;
        return std::dynamic_pointer_cast<Subscriber<T>>(it->second);
    }

 private:
    explicit Node(const std::string& node_name, const std::string& name_space = "");

    template <typename T>
    std::shared_ptr<Subscriber<T>> AddSubscriber(
            RoleAttributes attr, const CallbackFunc<T>& callback, uint32_t pending,
            OverflowPolicy policy = OverflowPolicy::DROP_OLDEST,
            uint32_t block_timeout_ms = DEFAULT_BLOCK_TIMEOUT_MS,
            uint32_t fanout_wait_capacity = DEFAULT_FANOUT_WAIT_CAPACITY) {
        if (!node_channel_impl_->FillInAttr(
                &attr, std::is_same<T, const transport::ReadableLoan>::value)) return nullptr;
        const auto key = std::make_pair(attr.channel_name, attr.transport_mode);
        auto sub = std::make_shared<Subscriber<T>>(attr, callback, pending, policy,
                                                   block_timeout_ms, fanout_wait_capacity);
        std::shared_ptr<SubscriberBase> retired;
        {
            // Reserve the key without holding the map lock during discovery.
            std::lock_guard<std::mutex> lock(subscribers_mutex_);
            auto entry = subscribers_.emplace(key, nullptr);
            auto& previous = entry.first->second;
            if (!entry.second && (!previous || previous->IsInit())) {
                AWARN << "Duplicate subscriber on " << attr.channel_name;
                return nullptr;
            }
            retired = std::move(previous);
        }
        retired.reset();  // Release user callback captures outside the map lock.
        const bool ok = sub->Init();
        std::lock_guard<std::mutex> lock(subscribers_mutex_);
        if (!ok) {
            subscribers_.erase(key);
            return nullptr;
        }
        subscribers_.at(key) = sub;
        return sub;
    }

    std::vector<std::shared_ptr<SubscriberBase>> Subscribers();
    std::string node_name_;
    std::string name_space_;
    std::unique_ptr<NodeChannelImpl> node_channel_impl_;
    std::mutex subscribers_mutex_;
    using SubscriberKey = std::pair<std::string, OptionalMode>;
    std::map<SubscriberKey, std::shared_ptr<SubscriberBase>> subscribers_;
};

}  // namespace cmw
}  // namespace hnu
#endif
