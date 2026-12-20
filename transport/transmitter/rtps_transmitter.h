#ifndef CMW_TRANSPORT_TRANSMITTER_RTPS_TRANSMITTER_H_
#define CMW_TRANSPORT_TRANSMITTER_RTPS_TRANSMITTER_H_

#include <cstring>
#include <memory>

#include <cmw/serialize/data_stream.h>
#include <cmw/transport/rtps/participant.h>
#include <cmw/transport/rtps/serialized_writer.h>
#include <cmw/transport/transmitter/transmitter.h>

namespace hnu {
namespace cmw {
namespace transport {

template <typename M>
class RtpsTransmitter : public Transmitter<M> {
 public:
  using MessagePtr = std::shared_ptr<M>;

  RtpsTransmitter(const RoleAttributes& attr, const ParticipantPtr& participant)
      : Transmitter<M>(attr), participant_(participant) {}

  void Enable() override {
    if (!this->enabled_ && participant_) {
      this->enabled_ = writer_.Open(participant_->fastrtps_participant(),
                                    this->attr_.channel_name, this->attr_.qos_profile);
    }
  }

  void Disable() override {
    writer_.Close();
    this->enabled_ = false;
  }

  bool Transmit(const MessagePtr& msg, const MessageInfo& msg_info) override {
    if (!this->enabled_ || !msg || participant_->is_shutdown()) {
      return false;
    }
    serialize::DataStream stream;
    stream << *msg;

    eprosima::fastrtps::rtps::WriteParams params;
    auto& identity = params.related_sample_identity();
    auto* guid = reinterpret_cast<char*>(&identity.writer_guid());
    static_assert(2 * ID_SIZE <= sizeof(identity.writer_guid()), "RTPS GUID too small");
    std::memcpy(guid, msg_info.sender_id().data(), ID_SIZE);
    std::memcpy(guid + ID_SIZE, msg_info.spare_id().data(), ID_SIZE);
    identity.sequence_number().high = static_cast<int32_t>(msg_info.seq_num() >> 32);
    identity.sequence_number().low = static_cast<uint32_t>(msg_info.seq_num());
    return writer_.Write(stream.data(), stream.ByteSize(), params);
  }

 private:
  ParticipantPtr participant_;
  SerializedWriter writer_;
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
