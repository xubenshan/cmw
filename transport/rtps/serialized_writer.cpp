#include <cmw/transport/rtps/serialized_writer.h>

#include <cstring>
#include <limits>
#include <mutex>

#include <fastrtps/rtps/RTPSDomain.h>
#include <fastrtps/rtps/participant/RTPSParticipant.h>

#include <cmw/transport/rtps/attributes_filler.h>

namespace hnu {
namespace cmw {
namespace transport {

SerializedWriter::SerializedWriter() = default;
SerializedWriter::~SerializedWriter() { Close(); }

bool SerializedWriter::Open(RTPSParticipant* participant, const std::string& topic,
                            const config::QosProfile& qos) {
  RtpsWriterAttributes attr;
  if (!participant || writer_ || !AttributesFiller::FillInWriterAttr(topic, qos, &attr)) {
    return false;
  }
  const auto& history = attr.Tatt.historyQos;
  keep_last_depth_ = history.kind == KEEP_LAST_HISTORY_QOS ? history.depth : 0;
  history_ = std::make_unique<WriterHistory>(attr.hatt);
  // Transient local samples must remain available to readers joining later.
  auto* listener = attr.watt.endpoint.durabilityKind == VOLATILE ? this : nullptr;
  writer_ = RTPSDomain::createRTPSWriter(participant, attr.watt, history_.get(), listener);
  if (!writer_ || !participant->registerWriter(writer_, attr.Tatt, attr.Wqos)) {
    Close();
    return false;
  }
  return true;
}

void SerializedWriter::Close() {
  if (writer_) {
    RTPSDomain::removeRTPSWriter(writer_);
    writer_ = nullptr;
  }
  history_.reset();
}

void SerializedWriter::onWriterChangeReceivedByAll(RTPSWriter*, CacheChange_t* change) {
  history_->remove_change_g(change);
}

bool SerializedWriter::Write(const char* data, size_t size, WriteParams params) {
  if (!writer_ || !data || !size || size > std::numeric_limits<uint32_t>::max()) {
    return false;
  }
  const auto length = static_cast<uint32_t>(size);
  auto* change = writer_->new_change([length] { return length; }, ALIVE);
  if (!change) {
    return false;
  }
  auto& payload = change->serializedPayload;
  if (!payload.data || payload.max_size < length) {
    writer_->release_change(change);
    return false;
  }
  std::memcpy(payload.data, data, length);
  payload.length = length;

  // The low-level WriterHistory does not implement the topic's KEEP_LAST policy.
  // Synchronize eviction and insertion with Fast DDS acknowledgements.
  std::lock_guard<RecursiveTimedMutex> lock(*history_->getMutex());
  if (!history_->add_change(change, params)) {
    writer_->release_change(change);
    return false;
  }
  // On success the history owns the change, which may already be acknowledged.
  // Evict only after insertion so a failed write preserves the previous sample.
  if (keep_last_depth_ && history_->getHistorySize() > keep_last_depth_) {
    history_->remove_min_change();
  }
  return true;
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
