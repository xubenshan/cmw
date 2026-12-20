#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/transport/transport.h>

namespace {

using namespace std::chrono_literals;
using namespace hnu::cmw::config;
using hnu::cmw::common::GlobalData;
using hnu::cmw::transport::Transport;

struct Inbox {
    std::mutex mutex;
    std::condition_variable ready;
    std::vector<uint64_t> values;
    bool matched = false;
};

bool CheckLateJoin(QosDurabilityPolicy durability, QosHistoryPolicy history) {
    RoleAttributes attr;
    attr.channel_name = "/cmw/test/late/" + std::to_string(getpid()) + "/" +
                        std::to_string(durability) + "/" + std::to_string(history);
    attr.channel_id = GlobalData::RegisterChannel(attr.channel_name);
    attr.qos_profile.durability = durability;
    attr.qos_profile.history = history;
    attr.qos_profile.depth = 2;

    auto inbox = std::make_shared<Inbox>();
    auto receive = [inbox](const std::shared_ptr<uint64_t>& value, const auto&, const auto&) {
        std::lock_guard<std::mutex> lock(inbox->mutex);
        if (*value == 0) {
            inbox->matched = true;
        } else {
            inbox->values.push_back(*value);
        }
        inbox->ready.notify_all();
    };
    auto* transport = Transport::Instance();
    auto invalid = attr;
    invalid.qos_profile.depth = std::numeric_limits<uint32_t>::max();
    if (transport->CreateTransmitter<uint64_t>(invalid) ||
        transport->CreateReceiver<uint64_t>(invalid, receive)) {
        std::cerr << "accepted an invalid depth\n";
        return false;
    }

    auto tx = transport->CreateTransmitter<uint64_t>(attr);
    for (uint64_t i = 1; i <= 3; ++i) {
        if (!tx || !tx->Transmit(std::make_shared<uint64_t>(i))) {
            return false;
        }
    }
    // No reader existed when samples 1, 2, and 3 were written.
    auto rx = transport->CreateReceiver<uint64_t>(attr, receive);
    auto conflict = attr;
    conflict.qos_profile.reliability = RELIABILITY_BEST_EFFORT;
    if (!rx || transport->CreateReceiver<uint64_t>(conflict, receive)) {
        std::cerr << "failed to enforce shared reader reliability\n";
        return false;
    }
    conflict = attr;
    conflict.qos_profile.durability = durability == DURABILITY_VOLATILE
        ? DURABILITY_TRANSIENT_LOCAL : DURABILITY_VOLATILE;
    if (transport->CreateReceiver<uint64_t>(conflict, receive)) {
        std::cerr << "accepted conflicting durability\n";
        return false;
    }

    std::vector<uint64_t> expected;
    if (durability == DURABILITY_TRANSIENT_LOCAL) {
        expected = history == HISTORY_KEEP_ALL ? std::vector<uint64_t>{1, 2, 3}
                                               : std::vector<uint64_t>{2, 3};
        std::unique_lock<std::mutex> lock(inbox->mutex);
        if (!inbox->ready.wait_for(lock, 3s, [&] { return inbox->values.size() >= expected.size(); })) {
            std::cerr << "timed out waiting for historical samples\n";
            return false;
        }
    } else {
        // Establish a positive delivery signal before checking for stale samples.
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        do {
            if (!tx->Transmit(std::make_shared<uint64_t>(0))) {
                return false;
            }
            std::unique_lock<std::mutex> lock(inbox->mutex);
            if (inbox->ready.wait_for(lock, 50ms, [&] { return inbox->matched; })) {
                break;
            }
        } while (std::chrono::steady_clock::now() < deadline);
        std::lock_guard<std::mutex> lock(inbox->mutex);
        if (!inbox->matched) {
            return false;
        }
    }
    expected.push_back(4);
    if (!tx->Transmit(std::make_shared<uint64_t>(4))) {
        return false;
    }
    std::unique_lock<std::mutex> lock(inbox->mutex);
    const bool delivered = inbox->ready.wait_for(lock, 3s, [&] {
        return !inbox->values.empty() && inbox->values.back() == 4;
    });
    if (!delivered || inbox->values != expected) {
        std::cerr << "unexpected deliveries on " << attr.channel_name;
        for (auto value : inbox->values) {
            std::cerr << ' ' << value;
        }
        std::cerr << '\n';
        return false;
    }
    return true;
}

}  // namespace

int main() {
    if (!hnu::cmw::Init("cmw_rtps_behavior_test")) {
        return 1;
    }
    const bool ok = CheckLateJoin(DURABILITY_TRANSIENT_LOCAL, HISTORY_KEEP_LAST) &&
                    CheckLateJoin(DURABILITY_TRANSIENT_LOCAL, HISTORY_KEEP_ALL) &&
                    CheckLateJoin(DURABILITY_VOLATILE, HISTORY_KEEP_LAST);
    // Application handles can outlive Clear(). Destruction must not remove
    // an endpoint that Fast DDS already deleted along with its participant.
    RoleAttributes attr;
    attr.channel_name = "/cmw/test/shutdown/" + std::to_string(getpid());
    attr.channel_id = GlobalData::RegisterChannel(attr.channel_name);
    auto tx = Transport::Instance()->CreateTransmitter<uint64_t>(attr);
    hnu::cmw::Clear();
    return ok && tx && !tx->Transmit(std::make_shared<uint64_t>(5)) ? 0 : 1;
}
