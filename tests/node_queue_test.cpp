#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <unistd.h>
#include <cmw/init.h>
#include <cmw/task/task.h>

namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return false; \
} } while (false)

template <typename Predicate>
bool Wait(Predicate ready, std::chrono::milliseconds timeout = 3s) {
    const auto end = Clock::now() + timeout;
    while (!ready()) {
        if (Clock::now() >= end) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

enum class Action { Drain, Timeout, Close, SelfClose };

struct Gate {
    std::atomic<bool> probed{false}, entered{false}, release{false}, failed{false};
    std::atomic<size_t> completed{0};
    std::weak_ptr<SubscriberBase> close_on_release;
    std::vector<uint64_t> seen;

    void Record(uint64_t sequence) {
        if (!sequence) {
            probed = true;
            return;
        }
        seen.push_back(sequence);
        if (sequence == 1) {
            // The writer will not publish the next frame until we resume.
            Yield();
            entered = true;
            // Hold the callback, not the queue mutex. Bound even the failure path.
            if (!Wait([&] { return release.load(); }, 8s)) failed = true;
            if (auto self = close_on_release.lock()) self->Shutdown();
        }
        ++completed;
    }
};

bool CheckPolicy(Node& node, OptionalMode mode, OverflowPolicy policy, Action action,
                 const std::vector<uint64_t>& expected) {
    SubscriberConfig config;
    config.channel_name = "/cmw/test/queue/" + std::to_string(getpid()) + "/" +
                          std::to_string(static_cast<int>(policy)) + "/" +
                          std::to_string(static_cast<int>(action));
    config.transport_mode = mode;
    config.pending_queue_size = 2;
    config.overflow_policy = policy;
    config.block_timeout_ms = action == Action::Timeout ? 40 : 0;
    std::cerr << "testing " << config.channel_name << '\n';

    const bool loaned = mode == SHM_ZERO_COPY;
    auto pub = loaned ? nullptr : node.CreatePublisher<uint64_t>(config.channel_name, mode);
    auto image = loaned ? node.CreateZeroCopyPublisher(config.channel_name) : nullptr;
    CHECK(pub || image);
    auto send = [&](uint64_t n) {
        if (pub) return pub->Publish(n);
        auto loan = image->Loan(sizeof(n));
        if (!loan) return false;
        *loan.Construct<uint64_t>() = n;
        return image->Publish(std::move(loan));
    };
    auto gate = std::make_shared<Gate>();
    std::shared_ptr<SubscriberBase> sub;
    if (loaned) {
        sub = node.CreateZeroCopySubscriber(config,
            [gate](const std::shared_ptr<const transport::ReadableLoan>& loan) {
                const auto* n = loan->As<uint64_t>();
                if (n) gate->Record(*n);
                else gate->failed = true;
            });
    } else {
        sub = node.CreateSubscriber<uint64_t>(config, [gate](const auto& n) { gate->Record(*n); });
    }
    CHECK(sub && sub->GetOverflowPolicy() == policy && sub->PendingQueueSize() == 2);
    CHECK(!sub->GetPendingQueueStats().received);
    if (action == Action::SelfClose) gate->close_on_release = sub;

    // Fast DDS discovery may finish after topology matching. Only retry probes.
    const auto end = Clock::now() + 3s;
    do {
        CHECK(Clock::now() < end && send(0));
    } while (!Wait([&] { return gate->probed.load(); }, 50ms));
    CHECK(send(1) && Wait([&] { return gate->entered.load(); }));
    const auto first = sub->GetPendingQueueStats();
    CHECK(!first.pending && !first.Dropped());
    CHECK(send(2) && send(3));
    CHECK(Wait([&] { return sub->GetPendingQueueStats().received == first.received + 2; }));

    // A local RTPS Publish may synchronously enter the reader. Keep the test
    // controller free to release the callback while the fourth push waits.
    const bool block = policy == OverflowPolicy::BLOCK;
    const bool timeout = action == Action::Timeout;
    const bool closing = action == Action::Close || action == Action::SelfClose;
    const bool latest = policy == OverflowPolicy::KEEP_LATEST;
    bool published = false;
    const auto start = Clock::now();
    std::thread writer([&] { published = send(4); });
    const bool reached = Wait([&] {
        const auto s = sub->GetPendingQueueStats();
        if (timeout) return s.dropped_timeout == 1;
        if (block) return s.waiting == 1;
        return s.received == first.received + 3;
    });
    const auto full = sub->GetPendingQueueStats();
    const auto elapsed = Clock::now() - start;
    std::thread closer;
    bool cancelled = true;
    if (action == Action::Close) {
        closer = std::thread([&] { sub->Shutdown(); });
        // Shutdown must cancel pending and blocked pushes before joining the callback.
        cancelled = Wait([&] { return sub->GetPendingQueueStats().dropped_shutdown == 3; });
    }
    gate->release = true;
    writer.join();
    if (closer.joinable()) closer.join();
    CHECK(reached && published && cancelled);
    CHECK(full.pending == (latest ? 1u : 2u) && full.high_watermark == full.pending);
    CHECK(full.waiting == (block && !timeout ? 1u : 0u));
    CHECK(!timeout || elapsed >= 40ms);
    CHECK(Wait([&] { return gate->completed >= expected.size(); }));
    CHECK(!closing || !sub->IsInit());
    sub->Shutdown();
    CHECK(!gate->failed && gate->seen == expected);
    const auto s = sub->GetPendingQueueStats();
    CHECK(!s.pending && !s.waiting && s.high_watermark == full.high_watermark);
    CHECK(s.received == first.received + 3 && s.dequeued == first.dequeued + expected.size() - 1);
    CHECK(s.blocked == (block ? 1u : 0u));
    CHECK(s.dropped_oldest == (latest ? 2u : policy == OverflowPolicy::DROP_OLDEST ? 1u : 0u));
    CHECK(s.dropped_newest == (policy == OverflowPolicy::DROP_NEWEST ? 1u : 0u));
    CHECK(s.dropped_timeout == (timeout ? 1u : 0u));
    CHECK(s.dropped_shutdown == (closing ? 3u : 0u));
    CHECK(s.enqueued == first.enqueued + (timeout || closing || s.dropped_newest ? 2u : 3u));
    CHECK(s.received == s.dequeued + s.Dropped());
    // Growing the SHM segment requires all undelivered and in-flight loans back.
    CHECK(!image || image->Loan(1024 * 1024));
    return true;
}

// Clear stops the scheduler before the SHM dispatcher. Even when nobody calls
// Shutdown explicitly an unbounded enqueue must not prevent the worker exiting.
bool CheckGlobalShutdown(Node& node) {
    SubscriberConfig config;
    config.channel_name = "/cmw/test/clear/" + std::to_string(getpid());
    config.transport_mode = SHM;
    config.overflow_policy = OverflowPolicy::BLOCK;
    config.block_timeout_ms = 0;
    auto pub = node.CreatePublisher<uint64_t>(config.channel_name, SHM);
    auto sub = node.CreateSubscriber<uint64_t>(config, [](const auto&) { SleepFor(30s); });
    CHECK(pub && sub && pub->Publish(uint64_t{1}));
    CHECK(Wait([&] { return sub->GetPendingQueueStats().dequeued == 1; }));
    CHECK(pub->Publish(uint64_t{2}) && pub->Publish(uint64_t{3}));
    CHECK(Wait([&] { return sub->GetPendingQueueStats().waiting == 1; }));
    Clear();
    sub->Shutdown();
    auto final = sub->GetPendingQueueStats();
    CHECK(final.received == 3 && final.dequeued == 1 && final.dropped_shutdown == 2);
    CHECK(!final.waiting && !final.pending);
    return true;
}

bool Run(OptionalMode mode) {
    auto node = CreateNode("queue_" + std::to_string(getpid()));
    using Policy = OverflowPolicy;
    return node && CheckPolicy(*node, mode, Policy::DROP_OLDEST, Action::Drain, {1, 3, 4}) &&
           CheckPolicy(*node, mode, Policy::DROP_NEWEST, Action::Drain, {1, 2, 3}) &&
           CheckPolicy(*node, mode, Policy::KEEP_LATEST, Action::Drain, {1, 4}) &&
           CheckPolicy(*node, mode, Policy::BLOCK, Action::Drain, {1, 2, 3, 4}) &&
           CheckPolicy(*node, mode, Policy::BLOCK, Action::Timeout, {1, 2, 3}) &&
           CheckPolicy(*node, mode, Policy::BLOCK, Action::Close, {1}) &&
           CheckPolicy(*node, mode, Policy::BLOCK, Action::SelfClose, {1}) &&
           (mode != SHM || CheckGlobalShutdown(*node));
}
}  // namespace

int main(int argc, char** argv) {
    const std::string mode = argc == 2 ? argv[1] : "";
    if (mode != "rtps" && mode != "shm" && mode != "shm_zero_copy") return 2;
    alarm(25);  // Bound regressions that deadlock inside Publish or Shutdown.
    if (!hnu::cmw::Init("cmw_node_queue")) return 1;
    using namespace hnu::cmw::config;
    const bool ok = Run(mode == "rtps" ? RTPS : mode == "shm" ? SHM : SHM_ZERO_COPY);
    hnu::cmw::Clear();
    alarm(0);
    return ok ? 0 : 1;
}
