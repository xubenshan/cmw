#ifndef CMW_DATA_DATA_DISPATCHER_H_
#define CMW_DATA_DATA_DISPATCHER_H_

#include <memory>
#include <mutex>
#include <vector>


#include <cmw/time/time.h>
#include <cmw/data/channel_buffer.h>
#include <cmw/data/data_notifier.h>
#include <cmw/common/log.h>
#include <cmw/common/macros.h>
#include <cmw/state.h>

namespace hnu {
namespace cmw {
namespace data{

using hnu::cmw::Time;
using hnu::cmw::base::AtomicHashMap;

template <typename T>
class DataDispatcher{
    public:
        using BufferVector = 
            std::vector<std::weak_ptr<CacheBuffer<std::shared_ptr<T>>>>;
        ~DataDispatcher() {}

        void AddBuffer(const ChannelBuffer<T>& channel_buffer);

        bool Dispatch(const uint64_t channel_id, const std::shared_ptr<T>& msg);
    private:
        DataNotifier* notifier_ = DataNotifier::Instance();
        detail::ChannelRegistry<typename ChannelBuffer<T>::BufferType> buffers_;
    
        DECLARE_SINGLETON(DataDispatcher)
};

template <typename T>
inline DataDispatcher<T>::DataDispatcher() {}

template <typename T>
void DataDispatcher<T>::AddBuffer(const ChannelBuffer<T>& channel_buffer) {
    buffers_.Add(channel_buffer.channel_id(), channel_buffer.Buffer());
}

template <typename T>
bool DataDispatcher<T>::Dispatch(const uint64_t channel_id,
                                 const std::shared_ptr<T>& msg) {
    if (hnu::cmw::IsShutdown()) return false;
    const auto snapshot = buffers_.Get(channel_id);
    if (!snapshot) return false;
    for (const auto& entry : *snapshot) {
        if (auto buffer = entry.lock()) {
            std::lock_guard<std::mutex> lock(buffer->Mutex());
            buffer->Fill(msg);
        }
    }

    return notifier_->Notify(channel_id);   
}

}
}
}


#endif
