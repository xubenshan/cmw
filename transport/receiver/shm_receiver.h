#ifndef CMW_TRANSPORT_RECEIVER_SHM_RECEIVER_H_
#define CMW_TRANSPORT_RECEIVER_SHM_RECEIVER_H_

#include <cmw/transport/dispatcher/shm_dispatcher.h>
#include <cmw/transport/receiver/receiver.h>

namespace hnu {
namespace cmw {
namespace transport {

template <typename M>
class ShmReceiver : public Receiver<M> {
 public:
    ShmReceiver(const RoleAttributes& attr, const typename Receiver<M>::MessageListener& listener)
        : Receiver<M>(attr, listener), dispatcher_(ShmDispatcher::Instance()) {
        // User-supplied attributes may be reused by independent readers.
        // Keep the public role unchanged and use the endpoint identity internally.
        key_.channel_id = this->attr_.channel_id;
        key_.id = this->id_.HashValue();
    }

    ~ShmReceiver() override { dispatcher_->RemoveReceiver(key_); }

    // A callback may unsubscribe as soon as AddListener makes it visible.
    // Keeping a second enabled flag or sender list here would race with it.
    bool enabled() const override { return dispatcher_->HasReceiver(key_); }

    void Enable() override { dispatcher_->AddListener<M>(key_, MakeListener()); }
    void Disable() override { dispatcher_->RemoveListener<M>(key_); }

    void Enable(const RoleAttributes& opposite) override {
        dispatcher_->AddListener<M>(key_, opposite, MakeListener());
    }

    void Disable(const RoleAttributes& opposite) override {
        dispatcher_->RemoveListener<M>(key_, opposite);
    }

 private:
    MessageListener<M> MakeListener() const {
        // The worker may still hold a subscription snapshot. Do not
        // dereference the receiver after another thread begins destroying it.
        return [callback = this->msg_listener_, attr = this->attr_](
                   const std::shared_ptr<M>& msg, const MessageInfo& info) {
            if (callback) callback(msg, info, attr);
        };
    }

    ShmDispatcherPtr dispatcher_;
    RoleAttributes key_;
};

}  // namespace transport
}  // namespace cmw
}  // namespace hnu

#endif
