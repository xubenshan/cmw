#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include <cmw/init.h>

namespace {

using namespace std::chrono_literals;
using hnu::cmw::CreateNode;
using hnu::cmw::SubscriberConfig;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::discovery::TopologyManager;
using hnu::cmw::transport::RtpsDispatcher;
using hnu::cmw::transport::Transport;

// Count frames reaching the decoder independently of Node callbacks.
std::atomic<int> decoded_while_closed{0};
struct Probe : hnu::cmw::serialize::Serializable {
    uint64_t value = 0;
    void serialize(hnu::cmw::serialize::DataStream& stream) const override {
        stream.write(value);
    }
    bool unserialize(hnu::cmw::serialize::DataStream& stream) override {
        if (!stream.read(value)) return false;
        if (value == 1) ++decoded_while_closed;
        return true;
    }
};

bool CheckRtpsRelease() {
    const auto suffix = std::to_string(getpid());
    SubscriberConfig options;
    options.channel_name = "/cmw/test/reader_release/" + suffix;
    options.transport_mode = hnu::cmw::config::RTPS;
    auto tx = CreateNode("release_tx_" + suffix);
    auto rx = CreateNode("release_rx_" + suffix);
    auto pub = tx->CreatePublisher<Probe>(options.channel_name);
    if (!pub) return false;
    auto* dispatcher = RtpsDispatcher::Instance();
    auto received = std::make_shared<std::atomic<int>>(-1);
    auto callback = [received](const std::shared_ptr<Probe>& frame) {
        received->store(static_cast<int>(frame->value));
    };
    auto send_until = [&](int value) {
        Probe frame;
        frame.value = value;
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        do {
            if (!pub->Publish(frame)) return false;
            std::this_thread::sleep_for(10ms);
            if (received->load() == value) return true;
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    };

    auto first = rx->CreateSubscriber<Probe>(options, callback);
    if (!first || !send_until(0)) return false;
    const auto channel = first->ChannelId();
    options.qos_profile.reliability = hnu::cmw::config::RELIABILITY_BEST_EFFORT;
    if (tx->CreateSubscriber<Probe>(options, callback)) return false;
    first->Shutdown();
    if (dispatcher->HasChannel(channel) || pub->HasSubscriber()) return false;
    Probe frame;
    frame.value = 1;
    for (int i = 0; i < 5; ++i) {
        if (!pub->Publish(frame)) return false;
    }
    std::this_thread::sleep_for(50ms);
    if (decoded_while_closed != 0 || received->load() != 0) return false;

    // The previous QoS must no longer reserve this topic. A direct receiver
    // shares the new DDS reader and must survive the last Node unsubscribe.
    auto replacement = rx->CreateSubscriber<Probe>(options, callback);
    if (!replacement || !send_until(2)) return false;
    auto attr = options.Attributes();
    attr.channel_id = channel;
    auto direct = Transport::Instance()->CreateReceiver<Probe>(
        attr, [callback](const auto& msg, const auto&, const auto&) { callback(msg); });
    if (!direct) return false;
    replacement->Shutdown();
    if (!dispatcher->HasChannel(channel) || !send_until(3)) return false;
    direct.reset();
    if (dispatcher->HasChannel(channel) || decoded_while_closed != 0) return false;

    // A synchronous transport callback must not delete its own DDS reader
    // while Fast DDS is still using it. Wait until Disable() has returned.
    auto self = std::make_shared<std::weak_ptr<hnu::cmw::transport::Receiver<Probe>>>();
    auto self_closing = Transport::Instance()->CreateReceiver<Probe>(
        attr, [self, received](const auto& msg, const auto&, const auto&) {
            if (msg->value != 4) return;
            if (auto receiver = self->lock()) {
                receiver->Disable();
                received->store(4);
            }
        });
    if (!self_closing) return false;
    *self = self_closing;
    return send_until(4) && !dispatcher->HasChannel(channel);
}

bool CheckNodeDelivery(bool shm) {
    std::mutex mutex;
    std::condition_variable changed;
    std::array<bool, 2> ready{};
    std::array<uint64_t, 2> counts{};
    bool valid = true;
    auto listener = [&](size_t index) {
        return [&, index](const std::shared_ptr<uint64_t>& message) {
            std::lock_guard<std::mutex> lock(mutex);
            if (*message == 0) {
                ready[index] = true;
            } else if (*message != ++counts[index]) {
                std::cerr << "subscriber " << index << " expected "
                          << counts[index] << ", got " << *message << '\n';
                valid = false;
            }
            changed.notify_one();
        };
    };

    const std::string suffix = std::to_string(getpid());
    SubscriberConfig config;
    config.channel_name = "/cmw/test/node/" + suffix;
    // Preserve duplicates in the queue so a second delivery cannot be hidden
    // by the default keep-latest policy.
    config.pending_queue_size = 8;
    if (shm) config.transport_mode = hnu::cmw::config::SHM;
    auto source = CreateNode("source_" + suffix);
    auto first = CreateNode("first_" + suffix);
    auto second = CreateNode("second_" + suffix);
    auto publisher = shm ? source->CreatePublisher<uint64_t>(config.channel_name, config.transport_mode)
                         : source->CreatePublisher<uint64_t>(config.channel_name);
    auto sub1 = first->CreateSubscriber<uint64_t>(config, listener(0));
    auto sub2 = second->CreateSubscriber<uint64_t>(config, listener(1));
    if (!publisher || !sub1 || !sub2) {
        std::cerr << "failed to create node endpoints\n";
        return false;
    }

    const auto expected = shm ? hnu::cmw::config::SHM : hnu::cmw::config::RTPS;
    if (publisher->GetTransportMode() != expected || sub1->GetTransportMode() != expected ||
        sub2->GetTransportMode() != expected) return false;

    // Probe actual delivery, as joining the topology precedes DDS matching.
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (true) {
        if (!publisher->Publish(uint64_t{0})) {
            return false;
        }
        std::unique_lock<std::mutex> lock(mutex);
        if (changed.wait_for(lock, 50ms, [&] { return ready[0] && ready[1]; })) {
            break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            std::cerr << "node discovery timed out\n";
            return false;
        }
    }

    constexpr uint64_t shared = 16;
    constexpr uint64_t total = shared + 4;
    for (uint64_t sequence = 1; sequence <= total; ++sequence) {
        if (sequence == shared + 1) {
            sub1->Shutdown();
            std::vector<RoleAttributes> remaining;
            publisher->GetSubscribers(&remaining);
            std::vector<RoleAttributes> removed;
            TopologyManager::Instance()->channel_manager()->GetReadersOfNode(
                first->Name(), &removed);
            if (!removed.empty() || remaining.size() != 1 ||
                remaining.front().node_name != second->Name()) {
                std::cerr << "unexpected reader topology after shutdown\n";
                return false;
            }
        }
        if (!publisher->Publish(sequence)) {
            std::cerr << "publish failed at " << sequence << '\n';
            return false;
        }
        std::unique_lock<std::mutex> lock(mutex);
        if (!changed.wait_for(lock, 2s, [&] {
                return !valid || (counts[0] == std::min(sequence, shared) &&
                                  counts[1] == sequence);
            }) || !valid) {
            std::cerr << "delivery failed at " << sequence << " with counts "
                      << counts[0] << ", " << counts[1] << '\n';
            return false;
        }
    }
    sub2->Shutdown();
    std::lock_guard<std::mutex> lock(mutex);
    return valid && counts[0] == shared && counts[1] == total &&
           !publisher->HasSubscriber();
}

}  // namespace

int main(int argc, char** argv) {
    if (!hnu::cmw::Init("cmw_node_test")) {
        return 1;
    }
    const bool shm = argc == 2 && std::string(argv[1]) == "shm";
    const bool ok = CheckNodeDelivery(shm) && (shm || CheckRtpsRelease());
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
