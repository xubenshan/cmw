#ifndef CMW_TRANSPORT_RTPS_SERIALIZED_WRITER_H_
#define CMW_TRANSPORT_RTPS_SERIALIZED_WRITER_H_

#include <cstddef>
#include <memory>
#include <mutex>
#include <string>

#include <fastrtps/rtps/common/WriteParams.h>
#include <fastrtps/rtps/rtps_fwd.h>
#include <fastrtps/rtps/writer/WriterListener.h>

#include <cmw/config/qos_profile.h>

namespace hnu {
namespace cmw {
namespace transport {

// Both user messages and discovery events use the same RTPS ownership rules.
class SerializedWriter final : private eprosima::fastrtps::rtps::WriterListener {
 public:
  SerializedWriter();
  ~SerializedWriter() override;
  SerializedWriter(const SerializedWriter&) = delete;
  SerializedWriter& operator=(const SerializedWriter&) = delete;

  bool Open(eprosima::fastrtps::rtps::RTPSParticipant* participant,
            const std::string& topic, const config::QosProfile& qos);
  void Close();
  bool Write(const char* data, size_t size,
             eprosima::fastrtps::rtps::WriteParams params = {});

 private:
  void CloseLocked();
  void onWriterChangeReceivedByAll(
      eprosima::fastrtps::rtps::RTPSWriter* writer,
      eprosima::fastrtps::rtps::CacheChange_t* change) override;

  // An ACK wait temporarily releases the Fast DDS history lock. Keep the
  // writer alive and prevent other producers from taking the same slot.
  std::mutex write_mutex_;
  eprosima::fastrtps::rtps::RTPSWriter* writer_ = nullptr;
  std::unique_ptr<eprosima::fastrtps::rtps::WriterHistory> history_;
  size_t keep_last_depth_ = 0;
  bool reliable_ = false;
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
