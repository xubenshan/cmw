#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>
#include <cmw/init.h>
#include <cmw/task/task.h>

namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;
using transport::ReadableLoan;
using transport::WritableLoan;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return false; \
} } while (false)

template <typename Predicate>
bool Wait(Predicate ready) {
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!ready()) {
        if (std::chrono::steady_clock::now() > deadline) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

bool CheckQueue() {
    ShmVisitor<uint64_t> visitor(2);
    auto oldest = std::make_shared<uint64_t>(1);
    std::weak_ptr<uint64_t> ref(oldest);
    visitor.Push(oldest);
    oldest.reset();
    visitor.Push(std::make_shared<uint64_t>(2));
    visitor.Push(std::make_shared<uint64_t>(3));
    std::shared_ptr<uint64_t> msg;
    CHECK(ref.expired() && visitor.TryFetch(msg) && *msg == 2);
    CHECK(visitor.TryFetch(msg) && *msg == 3 && !visitor.TryFetch(msg));
    return true;
}

bool CheckConfig() {
    auto node = CreateNode("config_" + std::to_string(getpid()));
    const std::string image = "/cmw/test/configured_image";
    const std::string cmd = "/cmw/test/configured_cmd";
    auto writer = node->CreatePublisher<WritableLoan>(image);
    auto reader = node->CreateSubscriber<const ReadableLoan>(image, [](const auto&) {});
    CHECK(writer && reader && reader->GetTransportMode() == SHM_ZERO_COPY);
    CHECK(writer->HasSubscriber() && reader->HasPublisher());
    CHECK(node->GetSubscriber<const ReadableLoan>(image) == reader);
    // Explicit history is opt-in, and clearing it must release both queues.
    reader->SetHistoryDepth(1);
    auto sample = writer->Loan(1);
    CHECK(sample);
    *sample.data() = 75;
    CHECK(writer->Publish(std::move(sample)) && Wait([&] { return reader->HasReceived(); }));
    reader->Observe();
    CHECK(reader->GetLatestObserved() && reader->GetLatestObserved()->data()[0] == 75);
    reader->ClearData();
    CHECK(!reader->HasReceived() && reader->Empty() && writer->Loan(1024 * 1024));
    CHECK(!node->CreatePublisher<uint64_t>(image));
    CHECK(!node->CreateSubscriber<uint64_t>(image));
    CHECK(!node->CreateZeroCopySubscriber(image + "_other", nullptr));
    CHECK(!node->CreatePublisher<WritableLoan>(cmd));
    CHECK(!node->CreatePublisher<uint64_t>("", SHM));
    CHECK(!node->CreatePublisher<uint64_t>(cmd, HYBRID));
    CHECK(!node->CreateSubscriber<uint64_t>(cmd, nullptr, INTRA));
    RoleAttributes attr;
    attr.channel_name = cmd;
    attr.transport_mode = RTPS;
    CHECK(!node->CreateZeroCopyPublisher(attr));
    CHECK(!node->CreateZeroCopySubscriber(attr, [](const auto&) {}));
    auto pub = node->CreatePublisher<uint64_t>(cmd);
    auto sub = node->CreateSubscriber<uint64_t>(cmd);
    CHECK(pub && sub && pub->GetTransportMode() == RTPS && sub->GetTransportMode() == RTPS);
    SubscriberConfig options;
    options.channel_name = cmd;
    options.transport_mode = SHM;
    options.pending_queue_size = 0;
    CHECK(!node->CreateSubscriber<uint64_t>(options));
    options.pending_queue_size = 3;
    options.overflow_policy = static_cast<OverflowPolicy>(-1);
    CHECK(!node->CreateSubscriber<uint64_t>(options));
    options.overflow_policy = OverflowPolicy::DROP_NEWEST;
    const auto copy = options;
    auto local = node->CreateSubscriber<uint64_t>(copy);
    CHECK(local && local->GetTransportMode() == SHM && local->PendingQueueSize() == 3);
    CHECK(local->GetOverflowPolicy() == OverflowPolicy::DROP_NEWEST);
    CHECK(!local->HasPublisher() && !node->CreateSubscriber<uint64_t>(options));
    auto override = node->CreatePublisher<uint64_t>(cmd, SHM);
    CHECK(override && local->HasPublisher() && override->Publish(uint64_t{99}));
    CHECK(Wait([&] { return local->HasReceived(); }));
    node->Observe();
    CHECK(local->GetLatestObserved() && *local->GetLatestObserved() == 99);
    CHECK(!sub->HasReceived() && sub->Empty());
    return true;
}

bool CheckIsolation(const std::string& channel) {
    std::atomic<bool> invalid{false};
    std::atomic<int> rtps_count{0}, shm_count{0}, loan_count{0};
    std::shared_ptr<const ReadableLoan> retained;
    auto node = CreateNode("mixed_" + std::to_string(getpid()));
    auto rtps = node->CreatePublisher<uint64_t>(channel, RTPS);
    auto shm = node->CreatePublisher<uint64_t>(channel);  // Fixture default.
    auto zero = node->CreateZeroCopyPublisher(channel);
    CHECK(rtps && shm && zero && shm->GetTransportMode() == SHM);
    auto rtps_sub = node->CreateSubscriber<uint64_t>(channel, [&](const auto& msg) {
        if (*msg != 17 || !croutine::CRoutine::GetCurrentRoutine()) invalid = true;
        ++rtps_count;
    }, RTPS);
    CHECK(rtps_sub && rtps->HasSubscriber() && !shm->HasSubscriber() && !zero->HasSubscriber());
    auto shm_sub = node->CreateSubscriber<uint64_t>(channel, [&](const auto& msg) {
        if (*msg != 42 || !croutine::CRoutine::GetCurrentRoutine()) invalid = true;
        ++shm_count;
    });
    SubscriberConfig options;
    options.channel_name = channel;
    options.pending_queue_size = 4;
    auto zero_sub = node->CreateZeroCopySubscriber(options,
        [&](const std::shared_ptr<const ReadableLoan>& frame) {
            if (!croutine::CRoutine::GetCurrentRoutine()) invalid = true;
            if (loan_count == 0) {
                const auto* number = frame->As<uint64_t>();
                if (!number || *number != 901) invalid = true;
            } else {
                if (frame->size() != 1024 * 1024 || frame->data()[0] != 77) invalid = true;
                retained = frame;
            }
            ++loan_count;
        });
    CHECK(shm_sub && zero_sub && zero_sub->GetHistoryDepth() == 0);
    CHECK(node->GetSubscriber<uint64_t>(channel) == shm_sub);
    CHECK(node->GetSubscriber<uint64_t>(channel, RTPS) == rtps_sub);
    CHECK(node->GetSubscriber<const ReadableLoan>(channel, SHM_ZERO_COPY) == zero_sub);
    for (const auto& pub : std::vector<std::shared_ptr<PublisherBase>>{rtps, shm, zero}) {
        std::vector<RoleAttributes> peers;
        pub->GetSubscribers(&peers);
        CHECK(peers.size() == 1 && peers.front().transport_mode == pub->GetTransportMode());
    }
    for (const auto& sub : std::vector<std::shared_ptr<SubscriberBase>>{rtps_sub, shm_sub, zero_sub}) {
        std::vector<RoleAttributes> peers;
        sub->GetPublishers(&peers);
        CHECK(peers.size() == 1 && peers.front().transport_mode == sub->GetTransportMode());
    }

    for (int i = 0; i < 60 && !rtps_count; ++i) {
        CHECK(rtps->Publish(uint64_t{17}));
        std::this_thread::sleep_for(50ms);
    }
    CHECK(rtps_count && !shm_count && !loan_count);
    CHECK(shm->Publish(uint64_t{42}) && Wait([&] { return shm_count == 1; }));
    auto loan = zero->Loan(sizeof(uint64_t));
    CHECK(loan);
    *loan.Construct<uint64_t>() = 901;
    CHECK(zero->Publish(std::move(loan)) && !loan);
    CHECK(Wait([&] { return loan_count == 1; }));
    node->Observe();
    CHECK(rtps_sub->GetLatestObserved() && *rtps_sub->GetLatestObserved() == 17);
    CHECK(shm_sub->GetLatestObserved() && *shm_sub->GetLatestObserved() == 42);
    CHECK(zero_sub->HasReceived() && zero_sub->Empty() && !zero_sub->GetLatestObserved());

    // Growth requires the small sample to have been released by the coroutine.
    auto large = zero->Loan(1024 * 1024);
    CHECK(large);
    std::fill_n(large.data(), large.size(), uint8_t{77});
    CHECK(zero->Publish(std::move(large)) && Wait([&] { return loan_count == 2; }));
    CHECK(!invalid && shm_count == 1 && retained);
    node->ClearData();
    CHECK(!zero_sub->HasReceived() && !shm_sub->HasReceived() && shm_sub->Empty());
    zero_sub->Shutdown();
    CHECK(!zero->HasSubscriber() && rtps->HasSubscriber() && shm->HasSubscriber());
    zero->Shutdown();
    CHECK(!zero->Loan(32) && retained->data()[retained->size() - 1] == 77);
    retained.reset();
    return true;
}

bool CheckShutdown(const std::string& name) {
    std::atomic<bool> done{false};
    auto node = CreateNode("close_" + std::to_string(getpid()));
    auto pub = node->CreateZeroCopyPublisher(name);
    auto sub = node->CreateZeroCopySubscriber(name, [&](const auto&) {
        auto self = node->GetSubscriber<const ReadableLoan>(name, SHM_ZERO_COPY);
        if (self) {
            self->Shutdown();
            done = true;
        }
    });
    CHECK(pub && sub);
    auto loan = pub->Loan(1);
    CHECK(loan);
    *loan.data() = 1;
    CHECK(pub->Publish(std::move(loan)) && Wait([&] { return done.load(); }));
    CHECK(!sub->IsInit() && !pub->HasSubscriber());
    auto next = node->CreateZeroCopySubscriber(name, [](const auto&) {});
    CHECK(next && next != sub);
    auto large = pub->Loan(1024 * 1024);
    CHECK(large);
    std::fill_n(large.data(), large.size(), uint8_t{2});
    CHECK(pub->Publish(std::move(large)) && Wait([&] { return next->HasReceived(); }));
    // Synchronous discovery hooks must be able to query a closing endpoint.
    auto manager = discovery::TopologyManager::Instance()->channel_manager();
    std::atomic<int> leaves{0};
    auto connection = manager->AddChangeListener([&](const ChangeMsg& change) {
        if (change.role_attr.channel_name == name && change.operate_type == OPT_LEAVE) {
            pub->HasSubscriber();
            next->HasPublisher();
            ++leaves;
        }
    });
    next->Shutdown();
    pub->Shutdown();
    manager->RemoveChangeListener(connection);
    CHECK(leaves == 2);
    return true;
}

bool CheckSleepingCallback(const std::string& name) {
    std::atomic<bool> entered{false};
    auto node = CreateNode("sleep_" + std::to_string(getpid()));
    auto pub = node->CreateZeroCopyPublisher(name);
    auto sub = node->CreateZeroCopySubscriber(name, [&](const auto&) {
        entered = true;
        SleepFor(10s);
    });
    CHECK(pub && sub);
    auto first = pub->Loan(1);
    CHECK(first);
    *first.data() = 3;
    CHECK(pub->Publish(std::move(first)) && Wait([&] { return entered.load(); }));
    sub->Shutdown();
    // A cancelled coroutine does not resume to unwind its local stack.
    auto larger = pub->Loan(1024 * 1024);
    CHECK(larger);
    return true;
}

bool CheckSlowSubscriber(const std::string& name) {
    std::atomic<bool> unblock{false}, valid{true};
    std::atomic<int> slow_count{0}, fast_count{0};
    auto first = CreateNode("slow_" + std::to_string(getpid()));
    auto second = CreateNode("fast_" + std::to_string(getpid()));
    auto pub = first->CreateZeroCopyPublisher(name);
    SubscriberConfig config;
    config.channel_name = name;
    config.pending_queue_size = 2;
    auto slow = first->CreateZeroCopySubscriber(config, [&](const auto& frame) {
        const auto position = ++slow_count;
        const int value = frame->data()[0];
        if (position == 1) {
            if (value != 1 || !Wait([&] { return unblock.load(); }) || frame->data()[0] != 1)
                valid = false;
        } else if (value != position + 3) {
            valid = false;
        }
    });
    // The dispatcher enqueues for the first reader before waking the second.
    auto fast = second->CreateZeroCopySubscriber(name, [&](const auto& frame) {
        if (frame->data()[0] != fast_count + 1) valid = false;
        ++fast_count;
    });
    CHECK(pub && slow && fast);
    for (int n = 1; n <= 6; ++n) {
        auto loan = pub->Loan(1);
        CHECK(loan);
        *loan.data() = n;
        CHECK(pub->Publish(std::move(loan)));
        CHECK(Wait([&] { return fast_count == n && slow_count == 1; }));
    }
    unblock = true;
    CHECK(Wait([&] { return slow_count == 3; }));
    slow->Shutdown();
    fast->Shutdown();
    CHECK(valid && fast_count == 6 && slow_count == 3);
    CHECK(slow->GetOverflowPolicy() == OverflowPolicy::DROP_OLDEST);
    CHECK(slow->GetPendingQueueStats().dropped_oldest == 3);
    CHECK(fast->GetPendingQueueStats().dequeued == 6 && !fast->GetPendingQueueStats().Dropped());
    auto larger = pub->Loan(1024 * 1024);
    CHECK(larger);
    return true;
}

bool CheckRtpsRecreation(const std::string& name) {
    auto node = CreateNode("recreate_" + std::to_string(getpid()));
    auto pub = node->CreatePublisher<uint64_t>(name, RTPS);
    CHECK(pub);
    std::atomic<bool> stop{false}, valid{true};
    std::atomic<unsigned> permanent_count{0};
    auto monitor = CreateNode("monitor_" + std::to_string(getpid()));
    auto permanent = monitor->CreateSubscriber<uint64_t>(name, [&](const auto& msg) {
        if (*msg != 501) valid = false;
        ++permanent_count;
    }, RTPS);
    CHECK(permanent);
    std::thread writer([&] {
        while (!stop.load()) {
            if (!pub->Publish(uint64_t{501})) valid = false;
            std::this_thread::sleep_for(500us);
        }
    });
    for (unsigned i = 0; i < 16 && valid; ++i) {
        const auto before = permanent_count.load();
        auto received = std::make_shared<std::atomic<bool>>(false);
        auto sub = node->CreateSubscriber<uint64_t>(name, [received](const auto& value) {
            if (*value == 501) received->store(true);
        }, RTPS);
        if (!sub || !Wait([&] { return received->load() && permanent_count > before; })) {
            valid = false;
            break;
        }
        sub->Shutdown();
    }
    stop = true;
    writer.join();
    CHECK(valid && pub->HasSubscriber());
    permanent->Shutdown();
    CHECK(!pub->HasSubscriber());
    return true;
}
}  // namespace

int main() {
    if (!hnu::cmw::Init("cmw_node_transport")) return 1;
    const auto channel = "/cmw/test/modes/" + std::to_string(getpid());
    const bool ok = CheckQueue() && CheckConfig() && CheckIsolation(channel) &&
                    CheckShutdown(channel + "_close") && CheckSleepingCallback(channel + "_sleep") &&
                    CheckSlowSubscriber(channel + "_slow") && CheckRtpsRecreation(channel + "_rtps");
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
