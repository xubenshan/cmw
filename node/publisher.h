#ifndef CMW_NODE_PUBLISHER_H_
#define CMW_NODE_PUBLISHER_H_

#include <memory>
#include <type_traits>
#include <utility>

#include <cmw/discovery/topology_manager.h>
#include <cmw/node/publisher_base.h>
#include <cmw/transport/transport.h>

namespace hnu {
namespace cmw {

// Both transmitter types share endpoint registration and shutdown, but only
// the loaned endpoint can publish an in-place, move-only buffer.
template <typename Tx>
class PublisherEndpoint : public PublisherBase {
 public:
    using TransmitterPtr = std::shared_ptr<Tx>;
    using ChangeConnection = discovery::Manager::ChangeConnection;

    explicit PublisherEndpoint(const RoleAttributes& attr) : PublisherBase(attr) {}
    ~PublisherEndpoint() override { Shutdown(); }

    bool Init() override {
        std::unique_lock<std::mutex> guard(lock_);
        if (init_) return true;
        if (transitioning_) return false;
        if (!SupportsTransportMode(role_attr_.transport_mode,
                                   std::is_same<Tx, transport::ZeroCopyTransmitter>::value)) {
            AERROR << "Incompatible publisher type and transport mode on " << GetChannelName();
            return false;
        }
        auto tx = Open();
        if (!tx) return false;
        role_attr_.id = tx->id().HashValue();
        channel_manager_ = discovery::TopologyManager::Instance()->channel_manager();
        // Discovery invokes application listeners synchronously. They may
        // query this endpoint, so never hold its mutex during Join or Leave.
        transitioning_ = true;
        guard.unlock();
        const bool joined = channel_manager_->Join(role_attr_, RoleType::ROLE_WRITER);
        if (!joined) channel_manager_->Leave(role_attr_, RoleType::ROLE_WRITER);
        guard.lock();
        transitioning_ = false;
        if (!joined) return false;
        transmitter_ = std::move(tx);
        init_ = true;
        return true;
    }

    void Shutdown() override {
        std::unique_lock<std::mutex> guard(lock_);
        if (!init_.exchange(false)) return;
        transitioning_ = true;
        auto tx = std::move(transmitter_);
        guard.unlock();
        channel_manager_->Leave(role_attr_, RoleType::ROLE_WRITER);
        tx.reset();
        guard.lock();
        transitioning_ = false;
    }

    bool HasSubscriber() override {
        std::vector<RoleAttributes> matches;
        GetSubscribers(&matches);
        return !matches.empty();
    }

    void GetSubscribers(std::vector<RoleAttributes>* subscribers) override {
        std::lock_guard<std::mutex> guard(lock_);
        if (init_ && subscribers) channel_manager_->GetMatchingReaders(role_attr_, subscribers);
    }

 protected:
    // Keep the endpoint alive across an in-flight operation, including a
    // potentially blocking SHM loan, without holding the lifecycle lock.
    TransmitterPtr GetTransmitter() const {
        std::lock_guard<std::mutex> guard(lock_);
        return transmitter_;
    }

 private:
    virtual TransmitterPtr Open() = 0;
    bool transitioning_ = false;
    TransmitterPtr transmitter_;
    discovery::ChannelManagerPtr channel_manager_;
};

template <typename MessageT>
class Publisher : public PublisherEndpoint<transport::Transmitter<MessageT>> {
    using Base = PublisherEndpoint<transport::Transmitter<MessageT>>;
 public:
    using Base::Base;

    virtual bool Publish(const MessageT& msg) {
        return Publish(std::make_shared<MessageT>(msg));
    }

    virtual bool Publish(const std::shared_ptr<MessageT>& msg) {
        auto tx = this->GetTransmitter();
        return tx && msg && tx->Transmit(msg);
    }

 private:
    typename Base::TransmitterPtr Open() override {
        return transport::Transport::Instance()->CreateTransmitter<MessageT>(
            this->role_attr_, this->role_attr_.transport_mode);
    }
};

template <>
class Publisher<transport::WritableLoan> final
    : public PublisherEndpoint<transport::ZeroCopyTransmitter> {
 public:
    using PublisherEndpoint::PublisherEndpoint;

    transport::WritableLoan Loan(size_t bytes) {
        auto tx = GetTransmitter();
        return tx ? tx->Loan(bytes) : transport::WritableLoan{};
    }

    bool Publish(transport::WritableLoan&& loan) {
        auto tx = GetTransmitter();
        return tx && tx->Publish(std::move(loan));
    }

 private:
    TransmitterPtr Open() override {
        return transport::Transport::Instance()->CreateZeroCopyTransmitter(role_attr_);
    }
};

using ZeroCopyPublisher = Publisher<transport::WritableLoan>;

}  // namespace cmw
}  // namespace hnu
#endif
