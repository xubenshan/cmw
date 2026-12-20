#ifndef CMW_BASE_CONCURRENT_OBJECT_POOL_H_
#define CMW_BASE_CONCURRENT_OBJECT_POOL_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace hnu {
namespace cmw {
namespace base {

template <typename T>
class CCObjectPool : public std::enable_shared_from_this<CCObjectPool<T>> {
    struct Node {
        // A competing pop can still read the link after this slot was returned.
        // The head's generation prevents a stale CAS, not a race on the link.
        std::atomic<Node*> next{nullptr};
        bool constructed = false;
    };

    struct alignas(2 * sizeof(Node*)) Head {
        uintptr_t count;
        Node* node;
    };

 public:
    explicit CCObjectPool(uint32_t size)
        : capacity_(size), nodes_(new Node[size]),
          objects_(size ? allocator_.allocate(size) : nullptr) {
        for (uint32_t i = 1; i < size; ++i) {
            nodes_[i - 1].next.store(&nodes_[i], std::memory_order_relaxed);
        }
        free_head_.store({0, size ? nodes_.get() : nullptr}, std::memory_order_relaxed);
    }

    virtual ~CCObjectPool() {
        for (uint32_t i = 0; i < capacity_; ++i) {
            if (nodes_[i].constructed) allocator_.destroy(objects_ + i);
        }
        if (objects_) allocator_.deallocate(objects_, capacity_);
    }

    // Optional initialization before publishing the pool to worker threads.
    template <typename... Args>
    void ConstructAll(Args&&... args) {
        for (uint32_t i = 0; i < capacity_; ++i) {
            Construct(nodes_[i], std::forward<Args>(args)...);
        }
    }

    template <typename... Args>
    std::shared_ptr<T> ConstructObject(Args&&... args) {
        return Borrow([&](Node& node) { Construct(node, std::forward<Args>(args)...); });
    }

    std::shared_ptr<T> GetObject() {
        return Borrow([this](Node& node) {
            if (!node.constructed) InitDefault(node, std::is_default_constructible<T>{});
        });
    }

    void ReleaseObject(T* object) {
        auto* node = &nodes_[object - objects_];
        auto head = free_head_.load(std::memory_order_acquire);
        do {
            node->next.store(head.node, std::memory_order_relaxed);
        } while (!free_head_.compare_exchange_weak(
            head, {head.count + 1, node}, std::memory_order_acq_rel, std::memory_order_acquire));
    }

    uint32_t size() const { return capacity_; }

 private:
    template <typename... Args>
    void Construct(Node& node, Args&&... args) {
        T* ptr = objects_ + (&node - nodes_.get());
        if (node.constructed) allocator_.destroy(ptr);
        node.constructed = false;
        allocator_.construct(ptr, std::forward<Args>(args)...);
        node.constructed = true;
    }

    void InitDefault(Node& node, std::true_type) {
        // Default initialization leaves the 2 MiB coroutine stack untouched.
        ::new (static_cast<void*>(objects_ + (&node - nodes_.get()))) T;
        node.constructed = true;
    }

    void InitDefault(Node&, std::false_type) {
        throw std::logic_error("Initialize pool objects with ConstructAll or ConstructObject");
    }

    template <typename Initialize>
    std::shared_ptr<T> Borrow(Initialize initialize) {
        auto self = this->shared_from_this();
        auto head = free_head_.load(std::memory_order_acquire);
        while (head.node) {
            auto* next = head.node->next.load(std::memory_order_relaxed);
            if (free_head_.compare_exchange_weak(head, {head.count + 1, next},
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
                T* object = objects_ + (head.node - nodes_.get());
                try {
                    initialize(*head.node);
                } catch (...) {
                    ReleaseObject(object);
                    throw;
                }
                return std::shared_ptr<T>(object, [self](T* ptr) mutable {
                    self->ReleaseObject(ptr);
                    self.reset();  // A weak reference must not keep the pool alive.
                });
            }
        }
        return nullptr;
    }

    std::atomic<Head> free_head_;
    const uint32_t capacity_;
    std::unique_ptr<Node[]> nodes_;
    std::allocator<T> allocator_;
    T* const objects_;
};

}  // namespace base
}  // namespace cmw
}  // namespace hnu

#endif
