#ifndef CMW_TRANSPORT_RECEIVER_RTPS_RECEIVER_H_
#define CMW_TRANSPORT_RECEIVER_RTPS_RECEIVER_H_

#include <set>

#include <cmw/transport/receiver/receiver.h>
#include <cmw/transport/dispatcher/rtps_dispatcher.h>

namespace hnu {
namespace cmw {
namespace transport {

template <typename M>
class RtpsReceiver : public Receiver<M> {
 public:
    RtpsReceiver(const RoleAttributes& attr, const typename Receiver<M>::MessageListener& listener)
        : Receiver<M>(attr, listener), dispatcher_(RtpsDispatcher::Instance()), key_(this->attr_) {
        // Two transport users may reuse the same public role attributes.
        key_.id = this->id_.HashValue();
    }

    ~RtpsReceiver() override {
        Disable();
        for (auto id : senders_) {
            RoleAttributes sender;
            sender.id = id;
            dispatcher_->RemoveListener<M>(key_, sender);
        }
    }

    void Enable() override {
        if (!this->enabled_) {
            this->enabled_ = dispatcher_->AddListener<M>(key_, MakeListener());
        }
    }

    void Disable() override {
        if (!this->enabled_) return;
        dispatcher_->RemoveListener<M>(key_);
        this->enabled_ = false;
    }

    void Enable(const RoleAttributes& opposite) override {
        if (!senders_.count(opposite.id) &&
            dispatcher_->AddListener<M>(key_, opposite, MakeListener())) {
            senders_.insert(opposite.id);
        }
    }

    void Disable(const RoleAttributes& opposite) override {
        if (senders_.erase(opposite.id)) {
            dispatcher_->RemoveListener<M>(key_, opposite);
        }
    }

 private:
    MessageListener<M> MakeListener() const {
        // A signal snapshot can outlive the receiver, including when a
        // transport callback releases the last reference to its own endpoint.
        return [callback = this->msg_listener_, attr = this->attr_](
                   const std::shared_ptr<M>& msg, const MessageInfo& info) {
            if (callback) callback(msg, info, attr);
        };
    }

    RtpsDispatcherPtr dispatcher_;
    RoleAttributes key_;
    std::set<uint64_t> senders_;
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
