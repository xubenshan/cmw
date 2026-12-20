#include <cmw/transport/rtps/serialized_writer.h>

#include <chrono>
#include <cstring>
#include <limits>
#include <mutex>

#include <fastrtps/rtps/RTPSDomain.h>
#include <fastrtps/rtps/participant/RTPSParticipant.h>

#include <cmw/transport/rtps/attributes_filler.h>

namespace hnu {
namespace cmw {
namespace transport {
namespace {

// Limit only the wait for space in a reliable writer's history.
constexpr auto kHistoryWait = std::chrono::seconds(1);

}  // namespace

SerializedWriter::SerializedWriter() = default;
SerializedWriter::~SerializedWriter() { Close(); }

bool SerializedWriter::Open(RTPSParticipant* participant, const std::string& topic,
                            const config::QosProfile& qos) {
  std::lock_guard<std::mutex> guard(write_mutex_);
  RtpsWriterAttributes attr;
  if (!participant || writer_ || !AttributesFiller::FillInWriterAttr(topic, qos, &attr)) {
    return false;
  }
  const auto& history = attr.Tatt.historyQos;
  keep_last_depth_ = history.kind == KEEP_LAST_HISTORY_QOS ? history.depth : 0;
  reliable_ = attr.watt.endpoint.reliabilityKind == RELIABLE;
  history_ = std::make_unique<WriterHistory>(attr.hatt);
  // Transient local samples must remain available to readers joining later.
  auto* listener = attr.watt.endpoint.durabilityKind == VOLATILE ? this : nullptr;
  writer_ = RTPSDomain::createRTPSWriter(participant, attr.watt, history_.get(), listener);
  if (!writer_ || !participant->registerWriter(writer_, attr.Tatt, attr.Wqos)) {
    CloseLocked();
    return false;
  }
  return true;
}

void SerializedWriter::Close() {
  std::lock_guard<std::mutex> guard(write_mutex_);
  CloseLocked();
}

void SerializedWriter::CloseLocked() {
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
  std::lock_guard<std::mutex> guard(write_mutex_);
  if (!writer_ || !data || !size || size > std::numeric_limits<uint32_t>::max()) {
    return false;
  }

  std::unique_lock<RecursiveTimedMutex> lock(*history_->getMutex());
  if (reliable_ && keep_last_depth_ && history_->getHistorySize() >= keep_last_depth_) {
    // A fragmented sample may still need retransmission. Copy the sequence
    // number, not a cache pointer: the VOLATILE listener can free the sample
    // while Fast DDS releases this lock to wait for acknowledgements.
    const auto oldest = writer_->get_seq_num_min();
    const auto deadline = std::chrono::steady_clock::now() + kHistoryWait;
    if (!writer_->wait_for_acknowledgement(oldest, deadline, lock)) {
      return false;
    }
    // Only VOLATILE has a hard cache limit. Usually the listener already
    // freed this entry. ACK state can advance before the callback, e.g. when
    // a new reader does not need an older sample. Never remove its successor.
    if (history_->isFull() &&
        (writer_->get_seq_num_min() != oldest || !history_->remove_min_change())) {
      return false;
    }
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

  if (!history_->add_change(change, params)) {
    writer_->release_change(change);
    return false;
  }
  // TRANSIENT_LOCAL retains ACKed samples for late readers. For these writers
  // and BEST_EFFORT, trim only after insertion so a failed write preserves
  // the previous history. A VOLATILE reliable writer already had a free slot.
  if (keep_last_depth_ && history_->getHistorySize() > keep_last_depth_) {
    history_->remove_min_change();
  }
  return true;
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
