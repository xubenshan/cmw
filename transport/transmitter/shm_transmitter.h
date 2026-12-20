#ifndef CMW_TRANSPORT_TRANSMITTER_SHM_TRANSMITTER_H_
#define CMW_TRANSPORT_TRANSMITTER_SHM_TRANSMITTER_H_

#include <cstring>
#include <memory>
#include <mutex>

#include <cmw/common/util.h>
#include <cmw/serialize/data_stream.h>
#include <cmw/transport/shm/notifier_factory.h>
#include <cmw/transport/shm/readable_info.h>
#include <cmw/transport/shm/segment_factory.h>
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
          host_id_(common::Hash(attr.host_ip)) {}
    ~ShmTransmitter() override { Disable(); }

    void Enable() override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (this->enabled_) {
            return;
        }
        segment_ = SegmentFactory::CreateSegment(channel_id_);
        notifier_ = NotifierFactory::CreateNotifier();
        this->enabled_ = segment_ && notifier_;
    }

    void Disable() override {
        std::lock_guard<std::mutex> lock(mutex_);
        this->enabled_ = false;
        segment_.reset();
        notifier_ = nullptr;
    }

    bool Transmit(const MessagePtr& msg, const MessageInfo& info) override;

 private:
    std::mutex mutex_;
    SegmentPtr segment_;
    const uint64_t channel_id_;
    const uint64_t host_id_;
    NotifierPtr notifier_ = nullptr;
};

template <typename M>
bool ShmTransmitter<M>::Transmit(const MessagePtr& msg, const MessageInfo& info) {
    if (!msg) {
        return false;
    }
    serialize::DataStream stream;
    stream << *msg;
    const auto size = stream.ByteSize();

    // A concurrent remap or shutdown must not invalidate a writable block.
    std::lock_guard<std::mutex> lock(mutex_);
    WritableBlock wb;
    if (!this->enabled_ || !segment_->AcquireBlockToWrite(size, &wb)) {
        return false;
    }
    std::memcpy(wb.buf, stream.data(), size);
    wb.block->set_msg_size(size);

    // SHM stores sender, spare and sequence in this order. The serialized
    // payload can end at any byte offset, so the sequence may be unaligned.
    auto* metadata = wb.buf + size;
    const uint64_t sequence = info.seq_num();
    std::memcpy(metadata, info.sender_id().data(), ID_SIZE);
    std::memcpy(metadata + ID_SIZE, info.spare_id().data(), ID_SIZE);
    std::memcpy(metadata + 2 * ID_SIZE, &sequence, sizeof(sequence));
    wb.block->set_msg_info_size(MessageInfo::kSize);
    segment_->ReleaseWrittenBlock(wb);
    return notifier_->Notify(ReadableInfo(host_id_, wb.index, channel_id_));
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
