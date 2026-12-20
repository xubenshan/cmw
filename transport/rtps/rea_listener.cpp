#include <cmw/transport/rtps/rea_listener.h>

#include <fastrtps/rtps/reader/RTPSReader.h>
#include <fastrtps/rtps/history/ReaderHistory.h>

#include <cmw/common/global_data.h>

namespace hnu {
namespace cmw {
namespace transport {

ReaListener::ReaListener(const NewMsgCallback& callback, uint64_t channel_id)
    : channel_id_(channel_id), callback_(callback) {}

ReaListener::ReaListener(const NewMsgCallback& callback, const std::string& channel_name)
    : ReaListener(callback, common::GlobalData::RegisterChannel(channel_name)) {}

ReaListener::~ReaListener() = default;

void ReaListener::onNewCacheChangeAdded(
        eprosima::fastrtps::rtps::RTPSReader* reader,
        const eprosima::fastrtps::rtps::CacheChange_t* const change) {
    std::lock_guard<std::mutex> lock(mutex_);

    // Fast DDS exposes the writer's related_sample_identity as the received
    // sample identity. The RTPS history sequence is a different counter.
    const auto& identity = change->write_params.sample_identity();
    const auto* guid = reinterpret_cast<const char*>(&identity.writer_guid());
    static_assert(2 * ID_SIZE <= sizeof(identity.writer_guid()), "RTPS GUID too small");
    Identity sender(false), spare(false);
    sender.set_data(guid);
    spare.set_data(guid + ID_SIZE);
    MessageInfo info(sender, identity.sequence_number().to64long());
    info.set_spare_id(spare);
    info.set_channel_id(channel_id_);

    auto bytes = std::make_shared<std::string>(
        reinterpret_cast<const char*>(change->serializedPayload.data),
        change->serializedPayload.length);
    // Release the RTPS history entry after copying both payload and metadata.
    reader->getHistory()->remove_change(const_cast<eprosima::fastrtps::rtps::CacheChange_t*>(change));
    callback_(channel_id_, bytes, info);
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
