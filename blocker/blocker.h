#ifndef CMW_BLOCKER_BLOCKER_H_
#define CMW_BLOCKER_BLOCKER_H_


#include <cstddef>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>


namespace hnu {
namespace cmw {
namespace blocker {

class BlockerBase {

public:
    virtual ~BlockerBase() = default;

    virtual void Reset() = 0;
    virtual void ClearObserved() = 0;
    virtual void ClearPublished() = 0;
    virtual void Observe() = 0;
    virtual bool IsObservedEmpty() const = 0;
    virtual bool IsPublishedEmpty() const = 0;
    virtual bool Unsubscribe(const std::string& callback_id) = 0;

    virtual size_t capacity() const = 0;
    virtual void set_capacity(size_t capacity) = 0;
    virtual const std::string& channel_name() const = 0;
};

struct BlockerAttr {
  BlockerAttr() : capacity(10), channel_name("") {}
  explicit BlockerAttr(const std::string& channel)
      : capacity(10), channel_name(channel) {}
  BlockerAttr(size_t cap, const std::string& channel)
      : capacity(cap), channel_name(channel) {}
  BlockerAttr(const BlockerAttr& attr)
      : capacity(attr.capacity), channel_name(attr.channel_name) {}

  size_t capacity;
  std::string channel_name;
};

template <typename T>
class Blocker : public BlockerBase {
    friend class BlockerManager;

public:
    using MessageType = T;
    using MessagePtr = std::shared_ptr<T>;
    using MessageQueue = std::list<MessagePtr>;
    using Callback = std::function<void(const MessagePtr&)>;
    using CallbackMap = std::unordered_map<std::string, Callback>;
    using Iterator = typename std::list<std::shared_ptr<T>>::const_iterator;

    explicit Blocker(const BlockerAttr& attr);
    virtual ~Blocker();

    void Publish(const MessageType& msg);
    void Publish(const MessagePtr& msg);

    void ClearObserved() override;
    void ClearPublished() override;
    void Observe() override;
    bool IsObservedEmpty() const override;
    bool IsPublishedEmpty() const override;

    bool Subscribe(const std::string& callback_id, const Callback& callback);
    bool Unsubscribe(const std::string& callback_id) override;

    const MessageType& GetLatestObserved() const;
    const MessagePtr GetLatestObservedPtr() const;
    const MessagePtr GetOldestObservedPtr() const;
    const MessagePtr GetLatestPublishedPtr() const;

    Iterator ObservedBegin() const;
    Iterator ObservedEnd() const;

    size_t capacity() const override;
    void set_capacity(size_t capacity) override;
    const std::string& channel_name() const override;

private:

    void Reset() override;
    void Enqueue(const MessagePtr& msg);
    void Notify(const MessagePtr& msg);

    BlockerAttr attr_;
    MessageQueue observed_msg_queue_;
    MessageQueue published_msg_queue_;

    mutable std::mutex msg_mutex_;

    using CallbackPtr = std::shared_ptr<Callback>;
    std::unordered_map<std::string, CallbackPtr> published_callbacks_;
    std::mutex cb_mutex_;
    // Preserve serial delivery across publishers, including mutable callbacks.
    // A callback may publish recursively on this same thread.
    std::recursive_mutex delivery_mutex_;

};

template <typename T>
Blocker<T>::Blocker(const BlockerAttr& attr) : attr_(attr){}

template <typename T>
Blocker<T>::~Blocker() {
    published_msg_queue_.clear();
    observed_msg_queue_.clear();
    published_callbacks_.clear();
}

template <typename T>
void Blocker<T>::Publish(const MessageType& msg) {
  Publish(std::make_shared<MessageType>(msg));
}

template <typename T>
void Blocker<T>::Publish(const MessagePtr& msg) {
  Enqueue(msg);
  Notify(msg);
}

template <typename T>
void Blocker<T>::Reset() {
    {
        std::lock_guard<std::mutex> lock(msg_mutex_);
        observed_msg_queue_.clear();
        published_msg_queue_.clear();
    }

    decltype(published_callbacks_) retired;
    {
        std::lock_guard<std::mutex> lock(cb_mutex_);
        retired.swap(published_callbacks_);
    }
}

template <typename T>
void Blocker<T>::ClearObserved() {
    std::lock_guard<std::mutex> lock(msg_mutex_);
    observed_msg_queue_.clear();
}

template <typename T>
void Blocker<T>::ClearPublished() {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  published_msg_queue_.clear();
}

template <typename T>
void Blocker<T>::Observe() {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  observed_msg_queue_ = published_msg_queue_;
}

template <typename T>
bool Blocker<T>::IsObservedEmpty() const {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  return observed_msg_queue_.empty();
}

template <typename T>
bool Blocker<T>::IsPublishedEmpty() const {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  return published_msg_queue_.empty();
}

template <typename T>
bool Blocker<T>::Subscribe(const std::string& callback_id,
                           const Callback& callback){
    auto entry = std::make_shared<Callback>(callback);
    std::lock_guard<std::mutex> lock(cb_mutex_);
    return published_callbacks_.emplace(callback_id, entry).second;
}

template <typename T>
bool Blocker<T>::Unsubscribe(const std::string& callback_id) {
  CallbackPtr retired;
  {
    std::lock_guard<std::mutex> lock(cb_mutex_);
    auto it = published_callbacks_.find(callback_id);
    if (it == published_callbacks_.end()) return false;
    retired = std::move(it->second);
    published_callbacks_.erase(it);
  }
  return true;
}

template <typename T>
auto Blocker<T>::GetLatestObserved() const -> const MessageType& {
    std::lock_guard<std::mutex> lock(msg_mutex_);
    if (observed_msg_queue_.empty()) {
        // Only the by-reference API needs a default-constructible message.
        static const MessageType empty{};
        return empty;
    }

    return *observed_msg_queue_.front();
}

template <typename T>
auto Blocker<T>::GetLatestObservedPtr() const -> const MessagePtr {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  if (observed_msg_queue_.empty()) {
    return nullptr;
  }
  return observed_msg_queue_.front();
}

template <typename T>
auto Blocker<T>::GetOldestObservedPtr() const -> const MessagePtr {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  if (observed_msg_queue_.empty()) {
    return nullptr;
  }
  return observed_msg_queue_.back();
}

template <typename T>
auto Blocker<T>::GetLatestPublishedPtr() const -> const MessagePtr {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  if (published_msg_queue_.empty()) {
    return nullptr;
  }
  return published_msg_queue_.front();
}

template <typename T>
auto Blocker<T>::ObservedBegin() const -> Iterator {
  return observed_msg_queue_.begin();
}

template <typename T>
auto Blocker<T>::ObservedEnd() const -> Iterator {
  return observed_msg_queue_.end();
}

template <typename T>
size_t Blocker<T>::capacity() const {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  return attr_.capacity;
}


template <typename T>
void Blocker<T>::set_capacity(size_t capacity) {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  attr_.capacity = capacity;
  while (published_msg_queue_.size() > capacity) {
    published_msg_queue_.pop_back();
  }
}

template <typename T>
const std::string& Blocker<T>::channel_name() const {
  return attr_.channel_name;
}

template <typename T>
void Blocker<T>::Enqueue(const MessagePtr& msg) {
  std::lock_guard<std::mutex> lock(msg_mutex_);
  if (attr_.capacity == 0) return;
  published_msg_queue_.push_front(msg);
  while (published_msg_queue_.size() > attr_.capacity) {
    published_msg_queue_.pop_back();
  }
}

template <typename T>
void Blocker<T>::Notify(const MessagePtr& msg) {
  std::lock_guard<std::recursive_mutex> delivery(delivery_mutex_);
  std::vector<CallbackPtr> callbacks;
  {
    std::lock_guard<std::mutex> lock(cb_mutex_);
    callbacks.reserve(published_callbacks_.size());
    for (const auto& item : published_callbacks_) callbacks.push_back(item.second);
  }
  // A subscription change applies to the next snapshot. Keep the original
  // callable alive even if it removes itself during this invocation.
  for (const auto& callback : callbacks) (*callback)(msg);
}


}
}
}

#endif