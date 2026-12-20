#include <cmw/transport/dispatcher/rtps_dispatcher.h>
#include <cmw/transport/rtps/attributes_filler.h>
#include <fastrtps/rtps/RTPSDomain.h>
#include <fastrtps/rtps/reader/RTPSReader.h>
namespace hnu    {
namespace cmw   {
namespace transport {

RtpsDispatcher::RtpsDispatcher() : participant_(nullptr) {}
RtpsDispatcher::~RtpsDispatcher() { Shutdown(); }

void RtpsDispatcher::Shutdown() {
  if (is_shutdown_.exchange(true)) {
    return;
  }

  {
    std::lock_guard<std::mutex> lock(readers_mutex_);
    for (auto& item : readers_) {
      if (item.second.reader != nullptr) {
        RTPSDomain::removeRTPSReader(item.second.reader);
      }
    }
    readers_.clear();
  }

  participant_ = nullptr;
}

bool RtpsDispatcher::AddReader(const RoleAttributes& self_attr,
                               const MessageListener<std::string>& listener,
                               const RoleAttributes* opposite_attr) {
    RtpsReaderAttributes attr;
    if (!AttributesFiller::FillInReaderAttr(self_attr.channel_name, self_attr.qos_profile, &attr)) {
        return false;
    }
    std::lock_guard<std::mutex> lock(readers_mutex_);
    if (is_shutdown_.load() || !participant_) {
        return false;
    }
    auto connect = [&] {
        if (opposite_attr) {
            Dispatcher::AddListener<std::string>(self_attr, *opposite_attr, listener);
        } else {
            Dispatcher::AddListener<std::string>(self_attr, listener);
        }
    };
    const auto& endpoint = attr.ratt.endpoint;
    auto it = readers_.find(self_attr.channel_id);
    if (it != readers_.end()) {
        // Never expose a rejected subscription to in-flight history replay.
        if (it->second.reliability != endpoint.reliabilityKind ||
            it->second.durability != endpoint.durabilityKind) {
            return false;
        }
        connect();
        return true;
    }
    auto* participant = participant_->fastrtps_participant();
    if (!participant) {
        return false;
    }
    Reader entry;
    entry.reliability = endpoint.reliabilityKind;
    entry.durability = endpoint.durabilityKind;
    entry.reader_listener = std::make_shared<ReaListener>(
        std::bind(&RtpsDispatcher::OnMessage, this, std::placeholders::_1,
                  std::placeholders::_2, std::placeholders::_3), self_attr.channel_name);
    entry.mp_history = std::make_unique<ReaderHistory>(attr.hatt);
    entry.reader = RTPSDomain::createRTPSReader(
        participant, attr.ratt, entry.mp_history.get(), entry.reader_listener.get());
    if (!entry.reader) {
        return false;
    }
    // A new transient-local reader may receive samples during registration.
    connect();
    if (!participant->registerReader(entry.reader, attr.Tatt, attr.Rqos)) {
        RTPSDomain::removeRTPSReader(entry.reader);
        if (opposite_attr) {
            Dispatcher::RemoveListener<std::string>(self_attr, *opposite_attr);
        } else {
            Dispatcher::RemoveListener<std::string>(self_attr);
        }
        return false;
    }
    readers_.emplace(self_attr.channel_id, std::move(entry));
    return true;
}

void RtpsDispatcher::OnMessage(uint64_t channel_id,
                               const std::shared_ptr<std::string>& msg_str,
                               const MessageInfo& msg_info) {
    if (is_shutdown_.load()) {
    return;
  }     

  ListenerHandlerBasePtr* handler_base = nullptr;
  if (msg_listeners_.Get(channel_id, &handler_base)) {
    auto handler =
        std::dynamic_pointer_cast<ListenerHandler<std::string>>(*handler_base);
    //根据信号执行注册的槽函数
    handler->Run(msg_str, msg_info);
  }
}

}
}
}
