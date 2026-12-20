
#include <cmw/discovery/communication/reader_listener.h>
#include <fastrtps/rtps/history/ReaderHistory.h>
#include <fastrtps/rtps/reader/RTPSReader.h>

namespace hnu {
namespace cmw {
namespace discovery{ 

ReaderListener::ReaderListener(const NewMsgCallback& callback)
    : callback_(callback) {}

ReaderListener::~ReaderListener(){
    std::lock_guard<std::mutex> lck(mutex_);
    callback_ = nullptr;
}

void ReaderListener::onNewCacheChangeAdded(
    eprosima::fastrtps::rtps::RTPSReader* reader,
    const eprosima::fastrtps::rtps::CacheChange_t* const change){
    
    std::lock_guard<std::mutex> lock(mutex_);
    const auto& payload = change->serializedPayload;
    std::string message(reinterpret_cast<const char*>(payload.data), payload.length);
    reader->getHistory()->remove_change(
        const_cast<eprosima::fastrtps::rtps::CacheChange_t*>(change));
    if (callback_) {
        callback_(message);
    }
}




}
}
}
