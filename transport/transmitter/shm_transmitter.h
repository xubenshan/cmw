#ifndef CMW_TRANSPORT_TRANSMITTER_SHM_TRANSMITTER_H_
#define CMW_TRANSPORT_TRANSMITTER_SHM_TRANSMITTER_H_

#include <memory>
#include <mutex>

#include <cmw/common/global_data.h>
#include <cmw/common/util.h>
#include <cmw/serialize/data_stream.h>
#include <cmw/transport/shm/shm_queue.h>
#include <cmw/transport/transmitter/transmitter.h>

namespace hnu {
namespace cmw {
namespace transport {

template <typename M>
class ShmTransmitter : public Transmitter<M> {
 public:
    using MessagePtr = std::shared_ptr<M>;

    explicit ShmTransmitter(const RoleAttributes& attr)
        : Transmitter<M>(attr),
          channel_id_(attr.channel_id),
          host_id_(common::Hash(common::GlobalData::Instance()->HostIp())) {}
    ~ShmTransmitter() override { Disable(); }

    void Enable() override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (this->enabled_) {
            return;
        }
        queue_ = ShmQueue::Open(host_id_, channel_id_, false);
        this->enabled_ = static_cast<bool>(queue_);
    }

    void Disable() override {
        std::lock_guard<std::mutex> lock(mutex_);
        this->enabled_ = false;
        queue_.reset();
    }

    bool Transmit(const MessagePtr& msg) override { return Send(msg, nullptr); }
    bool Transmit(const MessagePtr& msg, const MessageInfo& info) override {
        return Send(msg, &info);
    }

 private:
    bool Send(const MessagePtr& msg, const MessageInfo* info);

    std::mutex mutex_;
    std::unique_ptr<ShmQueue> queue_;
    const uint64_t channel_id_;
    const uint64_t host_id_;
};

template <typename M>
bool ShmTransmitter<M>::Send(const MessagePtr& msg, const MessageInfo* info) {
    if (!msg) {
        return false;
    }
    serialize::DataStream stream;
    stream << *msg;

    std::lock_guard<std::mutex> lock(mutex_);
    if (!this->enabled_) return false;
    // Allocate an automatic sequence in the same order as this handle publishes.
    if (info) return queue_->Write(stream.data(), stream.ByteSize(), *info);
    return queue_->Write(stream.data(), stream.ByteSize(), this->NextMessageInfo());
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
