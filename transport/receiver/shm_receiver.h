#ifndef CMW_TRANSPORT_RECEIVER_SHM_RECEIVER_H_
#define CMW_TRANSPORT_RECEIVER_SHM_RECEIVER_H_

#include <functional>
#include <cmw/common/log.h>
#include <cmw/transport/dispatcher/shm_dispatcher.h>
#include <cmw/transport/receiver/receiver.h>


namespace hnu    {
namespace cmw   {
namespace transport {

template <typename M>
class ShmReceiver : public Receiver<M>{
 public:
  ShmReceiver(const RoleAttributes& attr,
              const typename Receiver<M>::MessageListener& msg_listener);
  virtual ~ShmReceiver();

  void Enable() override;
  void Disable() override;

  void Enable(const RoleAttributes& opposite_attr) override;
  void Disable(const RoleAttributes& opposite_attr) override;

private:
    MessageListener<M> MakeListener() const {
        // A signal can retain its slot through the end of dispatch. Do not
        // dereference the receiver after another thread begins destroying it.
        return [callback = this->msg_listener_, attr = this->attr_](
                   const std::shared_ptr<M>& msg, const MessageInfo& info) {
            if (callback) {
                callback(msg, info, attr);
            }
        };
    }

    ShmDispatcherPtr dispatcher_;

};


template <typename M>
ShmReceiver<M>::ShmReceiver(
    const RoleAttributes& attr,
    const typename Receiver<M>::MessageListener& msg_listener)
    : Receiver<M>(attr, msg_listener) {
  //创建ShmDispatcher的全局单例
  dispatcher_ = ShmDispatcher::Instance();
}

template <typename M>
ShmReceiver<M>::~ShmReceiver() {
  Disable();
}


template <typename M>
void ShmReceiver<M>::Enable() {
  if (this->enabled_) {
    return;
  }
  this->enabled_ = dispatcher_->AddListener<M>(this->attr_, MakeListener());
}

template <typename M>
void ShmReceiver<M>::Disable() {
  if (!this->enabled_) {
    return;
  }

  dispatcher_->RemoveListener<M>(this->attr_);
  this->enabled_ = false;
}

template <typename M>
void ShmReceiver<M>::Enable(const RoleAttributes& opposite_attr) {
  dispatcher_->AddListener<M>(this->attr_, opposite_attr, MakeListener());
}

template <typename M>
void ShmReceiver<M>::Disable(const RoleAttributes& opposite_attr) {
  dispatcher_->RemoveListener<M>(this->attr_, opposite_attr);
}

}
}
}


#endif
