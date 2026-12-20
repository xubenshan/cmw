#include <cmw/transport/transport.h>


namespace hnu    {
namespace cmw   {
namespace transport {

Transport::Transport()
{
    CreateParticipant();
    rtps_dispatcher_ = RtpsDispatcher::Instance();
    rtps_dispatcher_->set_participant(participant_);
}

Transport::~Transport() { Shutdown(); }

std::shared_ptr<ZeroCopyTransmitter> Transport::CreateZeroCopyTransmitter(
    const RoleAttributes& attr) {
    if (is_shutdown_.load()) return nullptr;
    auto endpoint = attr;
    endpoint.transport_mode = SHM_ZERO_COPY;
    auto tx = std::make_shared<ZeroCopyTransmitter>(endpoint);
    return tx->enabled() ? tx : nullptr;
}

std::shared_ptr<ZeroCopyReceiver> Transport::CreateZeroCopyReceiver(
    const RoleAttributes& attr, ZeroCopyReceiver::Listener listener) {
    if (is_shutdown_.load()) return nullptr;
    auto endpoint = attr;
    endpoint.transport_mode = SHM_ZERO_COPY;
    auto rx = std::make_shared<ZeroCopyReceiver>(endpoint, std::move(listener));
    return rx->enabled() ? rx : nullptr;
}

void Transport::Shutdown()
{
    if(is_shutdown_.exchange(true)){
        return ;
    }

    if(participant_ != nullptr)
    {
        participant_->Shutdown();
    }
    participant_ = nullptr;
}

//创建Participant，此函数会在Transport构造函数中调用
void Transport::CreateParticipant(){

    std::string participant_name = 
            common::GlobalData::Instance()->HostName() + "+" + 
            std::to_string(common::GlobalData::Instance()->ProcessId());
    participant_ = std::make_shared<Participant>(participant_name , 11512);
}

}
}
}