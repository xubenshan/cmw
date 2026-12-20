#ifndef CMW_NODE_PUBLISHER_H_
#define CMW_NODE_PUBLISHER_H_

#include <memory>
#include <cmw/node/publisher_base.h>
#include <cmw/transport/transport.h>
#include <cmw/discovery/topology_manager.h>
#include <cmw/transport/transmitter/transmitter.h>
#include <cmw/transport/transmitter/rtps_transmitter.h>
#include <cmw/common/log.h>
namespace hnu    {
namespace cmw   {

template<typename MessageT>
class Publisher : public PublisherBase
{
public:
    using TransmitterPtr = std::shared_ptr<transport::Transmitter<MessageT>>;
    using ChangeConnection = typename discovery::Manager::ChangeConnection;

    explicit Publisher(const RoleAttributes& role_attr);
    virtual ~Publisher();


    bool Init() override;

    void Shutdown() override;

    bool HasSubscriber() override;

    void GetSubscribers(std::vector<RoleAttributes>* subscribers) override;

    virtual bool Publish(const MessageT& msg);
    virtual bool Publish(const std::shared_ptr<MessageT>& msg_ptr);

private:
    TransmitterPtr transmitter_;
    discovery::ChannelManagerPtr channel_manager_;

};

template<typename MessageT>
Publisher<MessageT>::Publisher(const RoleAttributes& role_attr)
    : PublisherBase(role_attr) , transmitter_(nullptr) , channel_manager_(nullptr){}

template<typename MessageT>
Publisher<MessageT>::~Publisher(){
    Shutdown();
}

template<typename MessageT>
bool Publisher<MessageT>::Init(){
    {
        std::lock_guard<std::mutex> lg(lock_);
        if(init_){
            return true;
        }
        transmitter_ = transport::Transport::Instance()->CreateTransmitter<MessageT>(role_attr_);
        if(transmitter_ == nullptr){
            return false;
        }
        init_ = true;
    }
    this->role_attr_.id = transmitter_->id().HashValue();
    channel_manager_ = 
        discovery::TopologyManager::Instance()->channel_manager();
    // The transport writer is already active and may serve several readers.
    // A single reader leaving the topology must not disable it.
    channel_manager_->Join(role_attr_, RoleType::ROLE_WRITER);
    return true;
}

template<typename MessageT>
void Publisher<MessageT>::Shutdown(){
    {
        std::lock_guard<std::mutex> lg(lock_);
        if(!init_){
            return;
        }
        init_ = false;
    }
    channel_manager_->Leave(role_attr_, RoleType::ROLE_WRITER);
    transmitter_ = nullptr;
    channel_manager_ = nullptr;
}

template<typename MessageT>
bool Publisher<MessageT>::Publish(const MessageT& msg){
    RETURN_VAL_IF(!PublisherBase::IsInit() , false);
    auto msg_ptr = std::make_shared<MessageT>(msg);
    return Publish(msg_ptr);
}

template<typename MessageT>
bool Publisher<MessageT>::Publish(const std::shared_ptr<MessageT>& msg_ptr){
    RETURN_VAL_IF(!PublisherBase::IsInit(), false);
    return transmitter_->Transmit(msg_ptr);
}

template<typename MessageT>
bool Publisher<MessageT>::HasSubscriber(){
    RETURN_VAL_IF(!PublisherBase::IsInit(), false);
    return channel_manager_->HasReader(role_attr_.channel_name);
}

template<typename MessageT>
void Publisher<MessageT>::GetSubscribers(std::vector<RoleAttributes>* subscribers){
    if(subscribers == nullptr){
        return;
    }

    if(!PublisherBase::IsInit()){
        return;
    }

    channel_manager_->GetReadersOfChannel(role_attr_.channel_name , subscribers);
}

}
}


#endif
