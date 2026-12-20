#ifndef CMW_BENCHMARK_CMW_ENDPOINTS_H_
#define CMW_BENCHMARK_CMW_ENDPOINTS_H_

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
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
using hnu::cmw::transport::ReadableLoan;
using hnu::cmw::transport::Transport;
using hnu::cmw::transport::ZeroCopyReceiver;
using hnu::cmw::transport::ZeroCopyTransmitter;

// Loans are local to one host. Use memcpy for the two potentially unaligned
// native-endian integers. The business payload starts immediately after them.
constexpr size_t kLoanHeaderBytes = 2 * sizeof(uint64_t);

// Fold all three sequence bytes covered by the 16-million-message limit.
// Vary the pattern within the frame as well as across queue rotations.
inline uint8_t PatternStart(uint64_t sequence) {
    return static_cast<uint8_t>(0xa5u ^ sequence ^ (sequence >> 8) ^ (sequence >> 16));
}

inline void FillPayload(uint8_t* data, size_t size, uint64_t sequence) {
    uint8_t value = PatternStart(sequence);
    for (size_t i = 0; i < size; ++i) data[i] = value++;
}

inline bool CheckPayload(const uint8_t* data, size_t size, uint64_t sequence) {
    uint8_t value = PatternStart(sequence);
    uint8_t mismatch = 0;
    for (size_t i = 0; i < size; ++i) mismatch |= data[i] ^ value++;
    return mismatch == 0;
}

struct Sample : public hnu::cmw::serialize::Serializable {
    uint64_t sequence = 0;  // zero is reserved for discovery and warm-up
    uint64_t timestamp_ns = 0;
    std::string payload;
    SERIALIZE(sequence, timestamp_ns, payload)
};

inline OptionalMode Mode(const Options& opt) {
    return opt.SharedMemory() ? OptionalMode::SHM : OptionalMode::RTPS;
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
        : bytes_(opt.bytes), fill_(opt.fill) {
        const auto attr = Attributes(opt, session);
        if (opt.ZeroCopy()) {
            loan_tx_ = Transport::Instance()->CreateZeroCopyTransmitter(attr);
            if (!loan_tx_) throw std::runtime_error("zero-copy publisher creation failed");
            return;
        }
        tx_ = Transport::Instance()->CreateTransmitter<Sample>(attr, Mode(opt));
        if (!tx_) throw std::runtime_error("publisher creation failed");
        sample_ = std::make_shared<Sample>();
        sample_->payload.assign(bytes_, 'x');
    }

    bool Write(uint64_t sequence, uint64_t stamp) {
        if (loan_tx_) {
            auto loan = loan_tx_->Loan(kLoanHeaderBytes + bytes_);
            if (!loan || !loan.data() || loan.size() != kLoanHeaderBytes + bytes_) return false;
            auto* data = loan.data();
            std::memcpy(data, &sequence, sizeof(sequence));
            std::memcpy(data + sizeof(sequence), &stamp, sizeof(stamp));
            FillPayload(data + kLoanHeaderBytes, bytes_, sequence);
            return loan_tx_->Publish(std::move(loan));
        }
        sample_->sequence = sequence;
        sample_->timestamp_ns = stamp;
        if (fill_) {
            // --size is positive. C++14 std::string::data() is read-only.
            FillPayload(reinterpret_cast<uint8_t*>(&sample_->payload[0]), bytes_, sequence);
        }
        return tx_->Transmit(sample_);
    }

 private:
    size_t bytes_;
    bool fill_;
    std::shared_ptr<ZeroCopyTransmitter> loan_tx_;
    std::shared_ptr<hnu::cmw::transport::Transmitter<Sample>> tx_;
    std::shared_ptr<Sample> sample_;
};

class Receivers {
 public:
    void Subscribe(const Options& opt, uint64_t session,
                   const std::function<void(size_t, uint64_t, uint64_t, bool)>& on_sample) {
        const auto attr = Attributes(opt, session);
        for (size_t i = 0; i < opt.consumers; ++i) {
            if (opt.ZeroCopy()) {
                auto rx = Transport::Instance()->CreateZeroCopyReceiver(
                    attr, [on_sample, i, bytes = opt.bytes](
                              const std::shared_ptr<const ReadableLoan>& loan,
                              const auto&, const auto&) {
                        if (!loan || !loan->data() || loan->size() != kLoanHeaderBytes + bytes) {
                            on_sample(i, 0, 0, false);
                            return;
                        }
                        const auto* data = loan->data();
                        uint64_t sequence, stamp;
                        std::memcpy(&sequence, data, sizeof(sequence));
                        std::memcpy(&stamp, data + sizeof(sequence), sizeof(stamp));
                        // Keep the loan pinned throughout verification and any slow callback.
                        on_sample(i, sequence, stamp,
                                  CheckPayload(data + kLoanHeaderBytes, bytes, sequence));
                    });
                if (!rx) throw std::runtime_error("zero-copy subscriber creation failed");
                loan_receivers_.push_back(std::move(rx));
                continue;
            }
            auto rx = Transport::Instance()->CreateReceiver<Sample>(
                attr, [on_sample, i, bytes = opt.bytes, fill = opt.fill](
                          const std::shared_ptr<Sample>& msg, const auto&, const auto&) {
                    const auto& payload = msg->payload;
                    const bool valid = payload.size() == bytes &&
                        (fill ? CheckPayload(reinterpret_cast<const uint8_t*>(payload.data()),
                                             bytes, msg->sequence)
                              : payload.front() == 'x' && payload.back() == 'x');
                    on_sample(i, msg->sequence, msg->timestamp_ns, valid);
                }, Mode(opt));
            if (!rx) throw std::runtime_error("subscriber creation failed");
            receivers_.push_back(std::move(rx));
        }
    }

 private:
    std::vector<std::shared_ptr<ZeroCopyReceiver>> loan_receivers_;
    std::vector<std::shared_ptr<hnu::cmw::transport::Receiver<Sample>>> receivers_;
};

}  // namespace cmw_bench
#endif
