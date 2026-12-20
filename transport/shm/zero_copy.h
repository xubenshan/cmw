#ifndef CMW_TRANSPORT_SHM_ZERO_COPY_H_
#define CMW_TRANSPORT_SHM_ZERO_COPY_H_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <new>
#include <type_traits>

#include <cmw/transport/common/endpoint.h>
#include <cmw/transport/message/message_info.h>

namespace hnu {
namespace cmw {
namespace transport {

class ShmQueue;
class ZeroCopyTransmitter;

// The typed helpers require the same ABI on both sides. The caller must also
// ensure that no member contains a pointer, handle or process-local reference.
template <typename T>
constexpr bool IsShmLayout() {
    return std::is_standard_layout<T>::value && std::is_trivial<T>::value &&
           (std::is_class<T>::value || std::is_arithmetic<T>::value) && alignof(T) <= 64;
}

// Unique ownership of one unpublished block. Dropping the loan cancels it.
// The pointer must not be used after Publish, Cancel or destruction.
class WritableLoan {
 public:
    WritableLoan() = default;
    ~WritableLoan() { Cancel(); }
    WritableLoan(const WritableLoan&) = delete;
    WritableLoan& operator=(const WritableLoan&) = delete;
    WritableLoan(WritableLoan&& other) noexcept;
    WritableLoan& operator=(WritableLoan&& other) noexcept;

    explicit operator bool() const { return !!queue_; }
    uint8_t* data() const { return data_; }
    size_t size() const { return size_; }
    void Cancel();

    // Default initialization deliberately leaves trivial fields uninitialized.
    // Fill every byte that will be consumed before publishing.
    template <typename T>
    T* Construct() {
        static_assert(IsShmLayout<T>(), "requires a trivial fixed-layout SHM type");
        if (size_ != sizeof(T)) return nullptr;
        return ::new (static_cast<void*>(data_)) T;
    }

 private:
    friend class ZeroCopyTransmitter;
    std::shared_ptr<ShmQueue> queue_;
    uint8_t* data_ = nullptr;
    size_t size_ = 0;
};

// Retain the shared_ptr, never just data(), when using the sample asynchronously.
// The last owner returns the block, even if its receiver has been destroyed.
class ReadableLoan {
 public:
    ~ReadableLoan();
    ReadableLoan(const ReadableLoan&) = delete;
    ReadableLoan& operator=(const ReadableLoan&) = delete;
    const uint8_t* data() const { return data_; }
    size_t size() const { return size_; }

    template <typename T>
    const T* As() const {
        static_assert(IsShmLayout<T>(), "requires a trivial fixed-layout SHM type");
        return size_ == sizeof(T) ? reinterpret_cast<const T*>(data_) : nullptr;
    }

 private:
    friend class ShmQueue;
    friend class ShmDispatcher;
    ReadableLoan() = default;
    std::shared_ptr<ShmQueue> queue_;
    const uint8_t* data_ = nullptr;
    size_t size_ = 0;
    uint64_t position_ = 0;
};

class ZeroCopyTransmitter final : public Endpoint {
 public:
    explicit ZeroCopyTransmitter(const RoleAttributes& attr);
    ZeroCopyTransmitter(const ZeroCopyTransmitter&) = delete;
    ZeroCopyTransmitter& operator=(const ZeroCopyTransmitter&) = delete;

    // Only one writable loan may be outstanding per transmitter. A different
    // writer on the same channel waits up to the queue's normal timeout.
    WritableLoan Loan(size_t bytes);
    bool Publish(WritableLoan&& loan);
    bool Publish(WritableLoan&& loan, const MessageInfo& info);

 private:
    std::shared_ptr<ShmQueue> queue_;
    uint64_t sequence_ = 0;
};

class ZeroCopyReceiver final : public Endpoint {
 public:
    using Listener = std::function<void(const std::shared_ptr<const ReadableLoan>&,
                                        const MessageInfo&, const RoleAttributes&)>;
    ZeroCopyReceiver(const RoleAttributes& attr, Listener listener);
    ~ZeroCopyReceiver() override;
    ZeroCopyReceiver(const ZeroCopyReceiver&) = delete;
    ZeroCopyReceiver& operator=(const ZeroCopyReceiver&) = delete;
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
