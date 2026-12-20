#ifndef CMW_TRANSPORT_TRANSMITTER_TRANSMITTER_H_
#define CMW_TRANSPORT_TRANSMITTER_TRANSMITTER_H_


#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

#include <cmw/transport/common/endpoint.h>
#include <cmw/transport/message/message_info.h>
#include <cmw/event/perf_event_cache.h>
namespace hnu    {
namespace cmw   {
namespace transport {

using namespace event;
template <typename M>
class Transmitter: public Endpoint
{

public:
    using MessagePtr = std::shared_ptr<M>;

    explicit Transmitter(const RoleAttributes& attr);

    virtual ~Transmitter();


    virtual void Enable() = 0;
    virtual void Disable() = 0;

    virtual void Enable(const RoleAttributes& attr);
    virtual void Disable(const RoleAttributes& attr);

    virtual bool Transmit(const MessagePtr& msg);
    virtual bool Transmit(const MessagePtr& msg, const MessageInfo& msg_info) = 0;

    uint64_t NextSeqNum() { return ++seq_num_; }
    uint64_t seq_num() const { return seq_num_; }

protected:
    MessageInfo NextMessageInfo() {
        MessageInfo info(this->id_, NextSeqNum());
        PerfEventCache::Instance()->AddTransportEvent(
            TransPerf::TRANSMIT_BEGIN, attr_.channel_id, info.seq_num());
        return info;
    }

    std::atomic<uint64_t> seq_num_;
};


template <typename M>
Transmitter<M>::Transmitter(const RoleAttributes& attr)
    : Endpoint(attr), seq_num_(0) {}

template <typename M>
Transmitter<M>::~Transmitter() {}

template <typename M>
bool Transmitter<M>::Transmit(const MessagePtr& msg) {
    return Transmit(msg, NextMessageInfo());
}

template <typename M>
void Transmitter<M>::Enable(const RoleAttributes& opposite_attr)
{
    (void)opposite_attr;
    Enable();
}

template <typename M>
void Transmitter<M>::Disable(const RoleAttributes& opposite_attr) {
  (void)opposite_attr;
  Disable();
}
 

}
}
}




#endif