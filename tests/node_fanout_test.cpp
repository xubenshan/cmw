#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include <unistd.h>

#include <cmw/init.h>

namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return false; \
} } while (false)

template <typename Predicate>
bool Wait(Predicate ready, std::chrono::milliseconds timeout = 2s) {
    const auto end = Clock::now() + timeout;
    while (!ready()) {
        if (Clock::now() >= end) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

enum class Action { Drain, Close, Timeout, Overload };

struct Gate {
    std::atomic<bool> slow_ready{false}, fast_ready{false}, held{false}, release{false};
    std::atomic<bool> failed{false};
    std::atomic<uint64_t> slow_count{0}, fast_count{0};
    Clock::time_point third_arrival;

    void Receive(bool slow, uint64_t sequence) {
        if (!sequence) {
            (slow ? slow_ready : fast_ready) = true;
            return;
        }
        auto& count = slow ? slow_count : fast_count;
        if (sequence != count + 1) failed = true;
        if (!slow && count == 2) third_arrival = Clock::now();
        if (slow && sequence == 1) {
            held = true;
            if (!Wait([&] { return release.load(); }, 8s)) failed = true;
        }
        ++count;
    }
};

bool CheckFanout(OptionalMode mode, bool slow_first, Action action) {
    const auto suffix = std::to_string(getpid()) + (slow_first ? "_slow_" : "_fast_") +
                        std::to_string(static_cast<int>(action));
    auto tx = CreateNode("tx_" + suffix);
    auto recorder = CreateNode("recorder_" + suffix);
    auto controller = CreateNode("controller_" + suffix);
    CHECK(tx && recorder && controller);
    SubscriberConfig config;
    config.channel_name = "/cmw/test/fanout/" + suffix;
    config.transport_mode = mode;
    config.pending_queue_size = 1;
    config.block_timeout_ms = action == Action::Timeout ? 200 : 5000;
    if (action == Action::Overload) config.fanout_wait_capacity = 1;
    std::cerr << "testing " << config.channel_name << '\n';

    const bool loaned = mode == SHM_ZERO_COPY;
    auto pub = loaned ? nullptr : tx->CreatePublisher<uint64_t>(config.channel_name, mode);
    auto image = loaned ? tx->CreateZeroCopyPublisher(config.channel_name) : nullptr;
    CHECK(pub || image);
    auto send = [&](uint64_t n) {
        if (pub) return pub->Publish(n);
        auto loan = image->Loan(sizeof(n));
        if (!loan) return false;
        *loan.Construct<uint64_t>() = n;
        return image->Publish(std::move(loan));
    };

    auto gate = std::make_shared<Gate>();
    auto subscribe = [&](bool slow) -> std::shared_ptr<SubscriberBase> {
        auto& node = slow ? recorder : controller;
        config.overflow_policy = slow ? OverflowPolicy::BLOCK : OverflowPolicy::KEEP_LATEST;
        if (loaned) {
            return node->CreateZeroCopySubscriber(config,
                [gate, slow](const std::shared_ptr<const transport::ReadableLoan>& loan) {
                    const auto* n = loan->As<uint64_t>();
                    if (n) gate->Receive(slow, *n);
                    else gate->failed = true;
                });
        }
        return node->CreateSubscriber<uint64_t>(config,
            [gate, slow](const auto& msg) { gate->Receive(slow, *msg); });
    };
    auto first = subscribe(slow_first);
    auto second = subscribe(!slow_first);
    CHECK(first && second);
    auto slow = slow_first ? first : second;
    auto fast = slow_first ? second : first;

    // Discovery probes are the only samples that may be retried.
    const auto deadline = Clock::now() + 3s;
    do {
        CHECK(Clock::now() < deadline && send(0));
    } while (!Wait([&] { return gate->slow_ready && gate->fast_ready; }, 50ms));
    CHECK(send(1) && Wait([&] { return gate->held && gate->fast_count == 1; }));
    const auto before = slow->GetPendingQueueStats();

    // Frame 2 occupies the slow queue. Pace by the fast callback so that
    // KEEP_LATEST cannot coalesce test samples. Frames 4 and 5 catch a mere
    // change of iteration order that still stalls the next dispatch.
    bool progressed = true;
    for (uint64_t n = 2; n <= 5; ++n) {
        const auto start = Clock::now();
        if (!send(n) || !Wait([&] { return gate->fast_count == n; })) {
            progressed = false;
            break;
        }
        if (n == 3) {
            const auto latency = gate->third_arrival - start;
            std::cerr << "slow_first=" << slow_first << " fast_third_us="
                      << std::chrono::duration_cast<std::chrono::microseconds>(latency).count()
                      << '\n';
        }
    }
    progressed = progressed && Wait([&] {
        return slow->GetPendingQueueStats().received == before.received + 4;
    });
    const auto full = slow->GetPendingQueueStats();
    std::thread closer;
    bool settled = true;
    if (action == Action::Close) {
        closer = std::thread([&] { slow->Shutdown(); });
        settled = Wait([&] { return slow->GetPendingQueueStats().dropped_shutdown == 4; });
    } else if (action == Action::Timeout) {
        settled = Wait([&] { return slow->GetPendingQueueStats().dropped_timeout == 3; });
    }
    gate->release = true;
    if (closer.joinable()) closer.join();

    CHECK(progressed && settled && full.pending == 1 && full.high_watermark == 1);
    if (action != Action::Timeout) {
        CHECK(full.waiting == (action == Action::Overload ? 1u : 3u));
        CHECK(full.dropped_timeout == 0);
    }
    const auto expected = action == Action::Drain ? 5u : action == Action::Overload ? 3u :
                          action == Action::Timeout ? 2u : 1u;
    CHECK(Wait([&] { return gate->slow_count == expected; }));
    slow->Shutdown();
    fast->Shutdown();
    CHECK(!gate->failed && gate->slow_count == expected && gate->fast_count == 5);
    const auto final = slow->GetPendingQueueStats();
    CHECK(!final.pending && !final.waiting && final.received == final.dequeued + final.Dropped());
    CHECK(final.dropped_timeout == (action == Action::Timeout ? 3u : 0u));
    CHECK(final.dropped_overload == (action == Action::Overload ? 2u : 0u));
    CHECK(final.dropped_shutdown == (action == Action::Close ? 4u : 0u));
    // Cancelled and expired zero-copy samples must not prevent segment growth.
    CHECK(!image || image->Loan(1024 * 1024));
    return true;
}

// A second reader can join after the shared dispatcher has already
// started waiting. It must be able to wake that dispatcher immediately.
bool CheckMembershipChange() {
    data::PendingQueue<int> queue(1, OverflowPolicy::BLOCK, 0);
    CHECK(queue.Push(std::make_shared<int>(1)));
    std::atomic<bool> accepted{false};
    std::thread producer([&] { accepted = queue.Push(std::make_shared<int>(2)); });
    const bool blocked = Wait([&] { return queue.Stats().waiting == 1; });
    queue.SetShared(true);
    const bool resumed = Wait([&] { return accepted.load(); });
    if (!resumed) queue.Close();
    producer.join();
    CHECK(blocked && resumed && queue.Stats().waiting == 1);
    queue.SetShared(false);
    std::shared_ptr<int> msg;
    CHECK(queue.TryFetch(msg) && *msg == 1);
    CHECK(queue.TryFetch(msg) && *msg == 2);
    CHECK(queue.Stats().waiting == 0 && queue.Stats().Dropped() == 0);
    CHECK(queue.Push(std::make_shared<int>(3)));
    std::thread last([&] { accepted = queue.Push(std::make_shared<int>(4)); });
    const bool alone = Wait([&] { return queue.Stats().waiting == 1; });
    queue.Close();
    last.join();
    CHECK(alone && !accepted && queue.Stats().dropped_shutdown == 2);

    data::PendingQueue<int> strict(1, OverflowPolicy::BLOCK, 20, 0);
    strict.SetShared(true);
    CHECK(strict.Push(std::make_shared<int>(1)));
    CHECK(!strict.Push(std::make_shared<int>(2)));
    CHECK(strict.Stats().dropped_timeout == 1 && !strict.Stats().dropped_overload);
    return true;
}

bool Run(OptionalMode mode) {
    return CheckMembershipChange() &&
           CheckFanout(mode, true, Action::Drain) &&
           CheckFanout(mode, false, Action::Drain) &&
           CheckFanout(mode, true, Action::Close) &&
           CheckFanout(mode, true, Action::Timeout) &&
           CheckFanout(mode, true, Action::Overload);
}
}  // namespace

int main(int argc, char** argv) {
    const std::string mode = argc == 2 ? argv[1] : "";
    if (mode != "rtps" && mode != "shm" && mode != "shm_zero_copy") return 2;
    alarm(25);
    if (!hnu::cmw::Init("cmw_node_fanout")) return 1;
    using namespace hnu::cmw::config;
    const bool ok = Run(mode == "rtps" ? RTPS : mode == "shm" ? SHM : SHM_ZERO_COPY);
    hnu::cmw::Clear();
    alarm(0);
    return ok ? 0 : 1;
}
