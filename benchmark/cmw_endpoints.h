#ifndef CMW_BENCHMARK_CMW_ENDPOINTS_H_
#define CMW_BENCHMARK_CMW_ENDPOINTS_H_

#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "transport_options.h"
#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>
#include <cmw/transport/transport.h>

namespace cmw_bench {
using hnu::cmw::common::GlobalData;
using hnu::cmw::config::OptionalMode;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::serialize::DataStream;
using hnu::cmw::transport::Transport;

struct Sample : public hnu::cmw::serialize::Serializable {
    uint64_t sequence = 0;  // zero is reserved for discovery and warm-up
    uint64_t timestamp_ns = 0;
    std::string payload;
    SERIALIZE(sequence, timestamp_ns, payload)
};

inline OptionalMode Mode(const Options& opt) {
    return opt.transport == "shm" ? OptionalMode::SHM : OptionalMode::RTPS;
}

inline RoleAttributes Attributes(const Options& opt, uint64_t session) {
    RoleAttributes attr;
    attr.channel_name = "/cmw/benchmark/" + opt.transport + "/" + std::to_string(session);
    attr.channel_id = GlobalData::RegisterChannel(attr.channel_name);
    attr.host_ip = GlobalData::Instance()->HostIp();
    attr.host_name = GlobalData::Instance()->HostName();
    attr.process_id = GlobalData::Instance()->ProcessId();
    attr.node_name = "transport_benchmark";
    attr.node_id = GlobalData::RegisterNode(attr.node_name);
    attr.qos_profile.depth = static_cast<uint32_t>(opt.depth);
    return attr;
}

inline bool Initialize(const char* name) { return hnu::cmw::Init(name); }
inline void Shutdown() { hnu::cmw::Clear(); }

class Publisher {
 public:
    Publisher(const Options& opt, uint64_t session)
        : tx_(Transport::Instance()->CreateTransmitter<Sample>(Attributes(opt, session), Mode(opt))),
          sample_(std::make_shared<Sample>()) {
        if (!tx_) throw std::runtime_error("publisher creation failed");
        sample_->payload.assign(opt.bytes, 'x');
    }

    bool Write(uint64_t sequence, uint64_t stamp) {
        sample_->sequence = sequence;
        sample_->timestamp_ns = stamp;
        return tx_->Transmit(sample_);
    }

 private:
    std::shared_ptr<hnu::cmw::transport::Transmitter<Sample>> tx_;
    std::shared_ptr<Sample> sample_;
};

class Receivers {
 public:
    void Subscribe(const Options& opt, uint64_t session,
                   const std::function<void(size_t, uint64_t, uint64_t, bool)>& on_sample) {
        const auto attr = Attributes(opt, session);
        for (size_t i = 0; i < opt.consumers; ++i) {
            auto rx = Transport::Instance()->CreateReceiver<Sample>(
                attr, [on_sample, i, bytes = opt.bytes](const std::shared_ptr<Sample>& msg,
                                                       const auto&, const auto&) {
                    const bool valid = msg->payload.size() == bytes &&
                        msg->payload.front() == 'x' && msg->payload.back() == 'x';
                    on_sample(i, msg->sequence, msg->timestamp_ns, valid);
                }, Mode(opt));
            if (!rx) throw std::runtime_error("subscriber creation failed");
            receivers_.push_back(std::move(rx));
        }
    }

 private:
    std::vector<std::shared_ptr<hnu::cmw::transport::Receiver<Sample>>> receivers_;
};

}  // namespace cmw_bench
#endif
