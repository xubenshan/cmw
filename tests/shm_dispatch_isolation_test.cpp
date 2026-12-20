#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>

#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/transport/transport.h>

namespace {

using namespace std::chrono_literals;
using hnu::cmw::common::GlobalData;
using hnu::cmw::config::OptionalMode;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::ReadableLoan;
using hnu::cmw::transport::ShmDispatcher;
using hnu::cmw::transport::ShmReceiver;
using hnu::cmw::transport::Transmitter;
using hnu::cmw::transport::Transport;
using hnu::cmw::transport::ZeroCopyTransmitter;
using Subscription = std::shared_ptr<void>;

#define CHECK(condition)                                                        \
    do {                                                                        \
        if (!(condition)) {                                                     \
            std::cerr << __FILE__ << ':' << __LINE__ << " failed " #condition   \
                      << '\n';                                                  \
            return false;                                                       \
        }                                                                       \
    } while (false)

constexpr uint64_t kBurst = 32;

// Send the same numbered messages through both public SHM paths.
class Channel {
 public:
    Channel(const std::string& name, bool loaned) : loaned_(loaned) {
        attr_.id = 42;  // Reused by distinct receivers on the same channel.
        attr_.channel_name = "/cmw/test/dispatch/" + std::to_string(getpid()) + "/" + name;
        attr_.channel_id = GlobalData::RegisterChannel(attr_.channel_name);
        auto* transport = Transport::Instance();
        if (loaned_) direct_ = transport->CreateZeroCopyTransmitter(attr_);
        else copied_ = transport->CreateTransmitter<uint64_t>(attr_, OptionalMode::SHM);
    }

    Subscription Subscribe(std::function<void(uint64_t)> receive) const {
        auto* transport = Transport::Instance();
        auto callback = [receive](const auto& msg, const MessageInfo& info, const RoleAttributes& self) {
            const auto* value = Value(msg);
            receive(value && *value == info.seq_num() && info.channel_id() == self.channel_id
                        ? *value : 0);
        };
        if (loaned_) return transport->CreateZeroCopyReceiver(attr_, callback);
        return transport->CreateReceiver<uint64_t>(attr_, callback, OptionalMode::SHM);
    }

    bool Send(uint64_t first, uint64_t last) {
        for (auto n = first; n <= last; ++n) {
            if (loaned_) {
                if (!direct_) return false;
                auto loan = direct_->Loan(sizeof(n));
                auto* value = loan.Construct<uint64_t>();
                if (!value) return false;
                *value = n;
                if (!direct_->Publish(std::move(loan))) return false;
            } else if (!copied_ || !copied_->Transmit(std::make_shared<uint64_t>(n))) {
                return false;
            }
        }
        return true;
    }

 private:
    static const uint64_t* Value(const std::shared_ptr<uint64_t>& msg) { return msg.get(); }
    static const uint64_t* Value(const std::shared_ptr<const ReadableLoan>& msg) {
        return msg ? msg->As<uint64_t>() : nullptr;
    }

    bool loaned_;
    RoleAttributes attr_{};
    std::shared_ptr<Transmitter<uint64_t>> copied_;
    std::shared_ptr<ZeroCopyTransmitter> direct_;
};

struct Sequence {
    std::mutex mutex;
    std::condition_variable changed;
    uint64_t received = 0;
    bool valid = true;

    void Record(uint64_t value) {
        std::lock_guard<std::mutex> lock(mutex);
        if (value != ++received) valid = false;
        changed.notify_one();
    }

    bool Complete(uint64_t expected = kBurst) {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, 3s, [&] { return !valid || received >= expected; }) &&
               valid && received == expected;
    }
};

// The callback only succeeds if the test explicitly releases it. A bounded
// fallback lets a regression that holds the global dispatch lock unwind.
struct Gate {
    std::promise<void> entered, release;
    std::future<void> arrived = entered.get_future();
    std::future<void> proceed = release.get_future();
    std::atomic<bool> finished{false};

    void Hold() {
        entered.set_value();
        finished.store(proceed.wait_for(6s) == std::future_status::ready);
    }
};

bool Isolated(bool loaned) {
    Channel slow("slow", loaned), fast("fast", loaned), added("slow", !loaned);
    Sequence blocked, existing, registered;
    Gate gate;
    auto a = slow.Subscribe([&](uint64_t n) {
        if (n == 1) gate.Hold();
        blocked.Record(n);
    });
    auto b = fast.Subscribe([&](uint64_t n) { existing.Record(n); });
    CHECK(a && b && slow.Send(1, 1));
    CHECK(gate.arrived.wait_for(3s) == std::future_status::ready);

    // Fill the 512-slot ring. Only the serialized path has already returned
    // slot 1. A blocked writer must not stop a different channel or another
    // mode on the same channel. The pending write must recover in order.
    const uint64_t full = loaned ? 512 : 513;
    CHECK(slow.Send(2, full));
    auto pending = std::async(std::launch::async, [&] { return slow.Send(full + 1, full + 1); });
    auto c = added.Subscribe([&](uint64_t n) { registered.Record(n); });
    const bool progressed = c && fast.Send(1, kBurst) && added.Send(1, kBurst) &&
                            existing.Complete() && registered.Complete() &&
                            pending.wait_for(10ms) == std::future_status::timeout;
    gate.release.set_value();
    CHECK(progressed && pending.get() && blocked.Complete(full + 1) && gate.finished.load());
    return true;
}

bool RemoveFromCallback(bool loaned) {
    Channel channel("self", loaned);
    Sequence remaining;
    std::atomic<unsigned> calls{0};
    std::promise<void> removed;
    auto done = removed.get_future();
    // Hand ownership to the callback explicitly. Do not use the arrival of
    // a message through a separate SHM mapping to synchronize test variables.
    std::promise<Subscription> owner;
    auto handle = owner.get_future();
    auto sibling = channel.Subscribe([&](uint64_t n) { remaining.Record(n); });
    auto self = channel.Subscribe([&](uint64_t n) {
        if (++calls == 1 && n == 1) {
            handle.get().reset();
            removed.set_value();
        }
    });
    CHECK(self && sibling);
    owner.set_value(std::move(self));
    CHECK(channel.Send(1, 1));
    CHECK(done.wait_for(3s) == std::future_status::ready);
    CHECK(channel.Send(2, kBurst) && remaining.Complete());
    CHECK(calls.load() == 1);
    return true;
}

bool ReopenFromCallback(bool loaned) {
    Channel channel("reopen", loaned);
    Gate gate;
    std::promise<bool> next;
    auto delivered = next.get_future();
    std::promise<Subscription> owner;
    auto handle = owner.get_future();
    Subscription replacement;
    auto original = channel.Subscribe([&](uint64_t n) {
        if (n != 1) return;
        handle.get().reset();
        replacement = channel.Subscribe([&](uint64_t value) {
            next.set_value(value == 2 && gate.finished.load());
        });
        gate.Hold();
    });
    CHECK(original);
    owner.set_value(std::move(original));
    CHECK(channel.Send(1, 1));
    CHECK(gate.arrived.wait_for(3s) == std::future_status::ready);
    const bool blocked = replacement && channel.Send(2, 2) &&
                         delivered.wait_for(20ms) == std::future_status::timeout;
    gate.release.set_value();
    CHECK(blocked && delivered.wait_for(3s) == std::future_status::ready && delivered.get());
    return true;
}

bool RemoveExternally(bool loaned) {
    Channel slow("remove", loaned), other("progress", loaned);
    Gate gate;
    Sequence progress;
    auto active = slow.Subscribe([&](uint64_t n) { if (n == 1) gate.Hold(); });
    auto fast = other.Subscribe([&](uint64_t n) { progress.Record(n); });
    CHECK(active && fast && slow.Send(1, 1));
    CHECK(gate.arrived.wait_for(3s) == std::future_status::ready);

    std::promise<void> removing;
    auto started = removing.get_future();
    auto removed = std::async(std::launch::async, [&, owner = std::move(active)]() mutable {
        removing.set_value();
        owner.reset();
        return gate.finished.load();
    });
    // Use delivery on an unrelated channel as the progress barrier. Destruction
    // must still be waiting for the in-flight callback at this point.
    const bool independent = started.wait_for(3s) == std::future_status::ready &&
                             other.Send(1, kBurst) && progress.Complete() &&
                             removed.wait_for(0s) == std::future_status::timeout;
    gate.release.set_value();
    CHECK(independent && removed.wait_for(3s) == std::future_status::ready && removed.get());
    return true;
}

bool RemoveBeforeDelivery(bool loaned) {
    Channel channel("snapshot", loaned);
    Sequence remaining;
    std::atomic<unsigned> calls{0};
    std::promise<Subscription> owner;
    auto handle = owner.get_future();
    auto first = channel.Subscribe([&](uint64_t n) {
        if (n == 1) {
            handle.get().reset();
            throw std::runtime_error("deliberate callback failure");
        }
    });
    auto skipped = channel.Subscribe([&](uint64_t) { ++calls; });
    auto last = channel.Subscribe([&](uint64_t n) { remaining.Record(n); });
    CHECK(first && skipped && last);
    owner.set_value(std::move(skipped));
    CHECK(channel.Send(1, kBurst) && remaining.Complete());
    CHECK(calls.load() == 0);
    return true;
}

bool Targeted() {
    RoleAttributes attr{};
    attr.channel_name = "/cmw/test/target/" + std::to_string(getpid());
    attr.channel_id = GlobalData::RegisterChannel(attr.channel_name);
    auto* transport = Transport::Instance();
    auto tx = transport->CreateTransmitter<uint64_t>(attr, OptionalMode::SHM);
    auto ignored = transport->CreateTransmitter<uint64_t>(attr, OptionalMode::SHM);
    CHECK(tx && ignored);
    Sequence received;
    auto rx = std::make_shared<ShmReceiver<uint64_t>>(attr,
        [&](const auto& msg, const auto&, const auto&) { received.Record(*msg); });
    rx->Enable(tx->attributes());
    CHECK(ShmDispatcher::Instance()->HasChannel(attr.channel_id));
    CHECK(ignored->Transmit(std::make_shared<uint64_t>(0)));
    CHECK(tx->Transmit(std::make_shared<uint64_t>(1)) && received.Complete(1));
    rx.reset();
    CHECK(!ShmDispatcher::Instance()->HasChannel(attr.channel_id));
    return true;
}

// Shutdown must not join its own worker or wait for a different blocked
// callback. The external join still has to wait and cancel the backlog.
bool ShutdownFromCallback(bool loaned) {
    Channel slow("closing", loaned), stop("stop", !loaned);
    Gate gate;
    std::atomic<unsigned> calls{0};
    std::promise<void> stopping;
    auto requested = stopping.get_future();
    auto a = slow.Subscribe([&](uint64_t n) {
        ++calls;
        if (n == 1) gate.Hold();
    });
    auto b = stop.Subscribe([&](uint64_t) {
        ShmDispatcher::Instance()->Shutdown();
        stopping.set_value();
    });
    CHECK(a && b && slow.Send(1, kBurst));
    CHECK(gate.arrived.wait_for(3s) == std::future_status::ready);
    CHECK(stop.Send(1, 1) && requested.wait_for(3s) == std::future_status::ready);
    CHECK(!slow.Subscribe([](uint64_t) {}));
    auto joined = std::async(std::launch::async, [] { ShmDispatcher::Instance()->Shutdown(); });
    const bool waiting = joined.wait_for(10ms) == std::future_status::timeout;
    gate.release.set_value();
    CHECK(waiting && joined.wait_for(3s) == std::future_status::ready);
    CHECK(gate.finished.load() && calls.load() == 1);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    const std::string mode = argc == 2 ? argv[1] : "";
    if (mode != "shm" && mode != "loaned") {
        std::cerr << "usage: shm_dispatch_isolation_test shm|loaned\n";
        return 2;
    }
    alarm(15);  // Also bound a deadlock inside unregister or shutdown.
    if (!hnu::cmw::Init("cmw_shm_dispatch_isolation")) return 1;
    const bool loaned = mode == "loaned";
    const bool ok = Isolated(loaned) && RemoveFromCallback(loaned) && RemoveExternally(loaned) &&
                    RemoveBeforeDelivery(loaned) && ReopenFromCallback(loaned) &&
                    (loaned || Targeted()) &&
                    ShutdownFromCallback(loaned);
    hnu::cmw::Clear();
    alarm(0);
    return ok ? 0 : 1;
}
