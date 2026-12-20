#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <cmw/init.h>
#include <cmw/task/task.h>

namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return false; \
} } while (false)

template <class Predicate>
bool Wait(Predicate ready) {
    const auto end = Clock::now() + 3s;
    while (!ready()) {
        if (Clock::now() >= end) return false;
        std::this_thread::sleep_for(100us);
    }
    return true;
}

template <class R>
bool Rejected(std::future<R> result, AsyncError expected) {
    if (result.wait_for(1s) != std::future_status::ready) return false;
    try {
        result.get();
    } catch (const AsyncTaskError& error) {
        return error.code() == expected;
    }
    return false;
}

bool Consistent(const AsyncQueueStats& s) {
    return s.submitted == s.accepted + s.rejected_full + s.timed_out +
                          s.rejected_shutdown + s.waiting &&
           s.accepted == s.pending + s.running + s.completed + s.cancelled &&
           s.pending <= s.high_watermark && s.high_watermark <= s.capacity &&
           s.wakeups <= s.accepted;
}

struct Gate {
    std::atomic<int> entered{0};
    std::atomic<bool> full{false}, nested_rejected{false}, release{false};
};

bool Saturate(uint32_t capacity) {
    const auto initial = GetAsyncQueueStats();
    CHECK(initial.capacity == capacity);
    auto gate = std::make_shared<Gate>();
    auto first = Async([gate] {
        ++gate->entered;
        return Wait([&] { return gate->release.load(); });
    });
    auto second = Async([gate] {
        ++gate->entered;
        if (!Wait([&] { return gate->full.load(); })) return false;
        // A worker must never block itself waiting for the queue it drains.
        gate->nested_rejected = Rejected(AsyncFor(1h, [] {}), AsyncError::QUEUE_FULL);
        return Wait([&] { return gate->release.load(); });
    });
    CHECK(Wait([&] { return gate->entered == 2; }));
    std::vector<std::future<uint32_t>> queued;
    for (uint32_t i = 0; i < capacity; ++i) queued.push_back(Async([i] { return i; }));
    CHECK(Rejected(Async([] { return 0; }), AsyncError::QUEUE_FULL));
    gate->full = true;
    CHECK(Wait([&] { return gate->nested_rejected.load(); }));
    const auto start = Clock::now();
    CHECK(Rejected(AsyncFor(20ms, [] {}), AsyncError::TIMEOUT));
    CHECK(Clock::now() - start >= 20ms);

    auto pending = std::async(std::launch::async, [] { return AsyncFor(5s, [] { return 42; }); });
    CHECK(Wait([] { return GetAsyncQueueStats().waiting == 1; }));
    const auto full = GetAsyncQueueStats();
    CHECK(Consistent(full) && full.running == 2 && full.pending == capacity);
    CHECK(full.rejected_full == 2 && full.timed_out == 1 && full.high_watermark == capacity);
    gate->release = true;
    CHECK(first.get() && second.get());
    for (uint32_t i = 0; i < capacity; ++i) CHECK(queued[i].get() == i);
    CHECK(pending.get().get() == 42);
    CHECK(Wait([&] { return GetAsyncQueueStats().completed == initial.completed + capacity + 3; }));
    return true;
}

bool CheckResults() {
    int value = 5;
    Async([](int& n) { n *= 2; }, std::ref(value)).get();
    auto ref = Async([&]() -> int& { return value; });
    CHECK(&ref.get() == &value && value == 10);
    auto owner = Async([n = std::make_unique<int>(11)]() mutable { return std::move(n); });
    CHECK(*owner.get() == 11);
    try {
        Async([] { throw std::domain_error("user error"); }).get();
        return false;
    } catch (const std::domain_error&) {}
    return true;
}

bool ConcurrentProducers() {
    std::vector<std::future<bool>> producers;
    for (int i = 0; i < 6; ++i) {
        producers.push_back(std::async(std::launch::async, [] {
            std::vector<std::future<int>> results;
            for (int n = 0; n < 100; ++n) {
                results.push_back(AsyncFor(5s, [n] { return n; }));
            }
            for (int n = 0; n < 100; ++n) if (results[n].get() != n) return false;
            return true;
        }));
    }
    for (auto& producer : producers) CHECK(producer.get());
    CHECK(Wait([] {
        const auto s = GetAsyncQueueStats();
        return Consistent(s) && s.completed == s.accepted && !s.waiting;
    }));
    return true;
}

bool CheckSelfShutdown() {
    for (bool global : {false, true}) {
        auto task = Async([global] {
            if (global) Clear();
            else TaskManager::Instance()->Shutdown();
            // Removing this worker would strand the future after this yield.
            SleepFor(1ms);
        });
        CHECK(task.wait_for(1s) == std::future_status::ready);
        try {
            task.get();
            return false;
        } catch (const std::logic_error&) {}
        CHECK(OK() && Async([] { return true; }).get());
    }
    return true;
}

// Run in a fresh process so Clear can race the first worker registration.
bool CheckFirstShutdown() {
    std::atomic<int> entered{0};
    std::atomic<bool> start{false};
    std::vector<std::future<bool>> producers;
    for (int k = 0; k < 8; ++k) {
        producers.push_back(std::async(std::launch::async, [&] {
            ++entered;
            while (!start.load()) std::this_thread::yield();
            std::vector<std::future<int>> jobs;
            for (int i = 0; i < 16; ++i) jobs.push_back(AsyncFor(3s, [i] { return i; }));
            for (int i = 0; i < 16; ++i) {
                if (jobs[i].wait_for(1s) != std::future_status::ready) return false;
                try {
                    if (jobs[i].get() != i) return false;
                } catch (const AsyncTaskError& e) {
                    if (e.code() != AsyncError::SHUTDOWN) return false;
                }
            }
            return true;
        }));
    }
    const bool ready = Wait([&] { return entered == 8; });
    start = true;
    std::this_thread::sleep_for(100us);
    Clear();
    CHECK(ready);
    for (auto& p : producers) CHECK(p.get());
    const auto s = GetAsyncQueueStats();
    CHECK(Consistent(s) && s.submitted == 128 && !s.pending && !s.running && !s.waiting);
    return true;
}

bool CloseWithPendingWork(uint32_t capacity) {
    auto gate = std::make_shared<Gate>();
    auto owner = std::make_shared<int>(1);
    std::weak_ptr<int> held = owner;
    auto sleeping = Async([gate, owner] {
        ++gate->entered;
        SleepFor(1h);
        return *owner;
    });
    owner.reset();
    auto running = Async([gate] {
        ++gate->entered;
        return Wait([&] { return gate->release.load(); });
    });
    CHECK(Wait([&] { return gate->entered == 2; }));
    std::vector<std::future<void>> queue;
    for (uint32_t i = 0; i < capacity; ++i) queue.push_back(Async([] {}));
    std::vector<std::future<std::future<void>>> waiters;
    for (int i = 0; i < 4; ++i) {
        waiters.push_back(std::async(std::launch::async, [] { return AsyncFor(5s, [] {}); }));
    }
    CHECK(Wait([&] { return GetAsyncQueueStats().waiting == waiters.size(); }));
    auto closer = std::async(std::launch::async, [] { Clear(); });
    for (auto& waiter : waiters) {
        CHECK(waiter.wait_for(1s) == std::future_status::ready);
        CHECK(Rejected(waiter.get(), AsyncError::SHUTDOWN));
    }
    for (auto& task : queue) CHECK(Rejected(std::move(task), AsyncError::SHUTDOWN));
    gate->release = true;
    closer.get();
    CHECK(running.get());
    CHECK(Rejected(std::move(sleeping), AsyncError::SHUTDOWN));
    CHECK(held.expired());
    CHECK(Rejected(Async([] { return 1; }), AsyncError::SHUTDOWN));
    const auto s = GetAsyncQueueStats();
    CHECK(Consistent(s) && !s.pending && !s.running && !s.waiting);
    CHECK(s.cancelled == capacity + 1 && s.rejected_shutdown == waiters.size() + 1);
    return true;
}
}  // namespace

int main(int argc, char** argv) {
    if (!hnu::cmw::Init("cmw_async_queue_test")) return 1;
    if (argc == 2 && std::string(argv[1]) == "--race") return CheckFirstShutdown() ? 0 : 1;
    const uint32_t capacity = argc == 2 && std::string(argv[1]) == "--small" ? 4 : 1000;
    // Concurrent first submissions also exercise worker initialization.
    return ConcurrentProducers() && Saturate(capacity) && CheckResults() && CheckSelfShutdown() &&
           CloseWithPendingWork(capacity) ? 0 : 1;
}
