#include <future>
#include <iostream>
#include <thread>
#include <vector>

#include <cmw/blocker/blocker_manager.h>

using namespace hnu::cmw::blocker;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return 1; \
} } while (false)

int main() {
    Blocker<int> blocker(BlockerAttr(1, "local"));
    std::vector<int> seen, counts;
    bool replaced = false;
    CHECK(blocker.Subscribe("reader", [&](const auto& msg) {
        seen.push_back(*msg);
        replaced = blocker.Unsubscribe("reader") &&
            blocker.Subscribe("reader", [&](const auto& value) { seen.push_back(-*value); });
    }));
    CHECK(!blocker.Subscribe("reader", [](const auto&) {}));
    CHECK(blocker.Subscribe("persistent", [&, calls = 0](const auto&) mutable {
        counts.push_back(++calls);
    }));
    blocker.Publish(1);
    blocker.Publish(2);
    CHECK(replaced && seen == std::vector<int>({1, -2}));
    CHECK(counts == std::vector<int>({1, 2}));
    CHECK(blocker.Unsubscribe("reader") && !blocker.Unsubscribe("reader"));

    CHECK(blocker.Subscribe("nested", [&](const auto& msg) {
        if (*msg == 3) blocker.Publish(4);
    }));
    blocker.Publish(3);
    CHECK(counts == std::vector<int>({1, 2, 3, 4}));
    CHECK(*blocker.GetLatestPublishedPtr() == 4);

    // An unrelated thread must be able to unsubscribe during an active call.
    std::promise<void> entered, resume;
    auto gate = resume.get_future();
    CHECK(blocker.Subscribe("slow", [&](const auto&) {
        entered.set_value();
        gate.wait();
    }));
    auto running = entered.get_future();
    std::thread writer([&] { blocker.Publish(5); });
    running.wait();
    const bool removed = blocker.Unsubscribe("slow");
    resume.set_value();
    writer.join();
    CHECK(removed);
    blocker.Publish(6);
    CHECK(counts.size() == 6);

    // Concurrent publishers must still serialize the same mutable callback.
    std::thread a([&] { for (int i = 0; i < 1000; ++i) blocker.Publish(7); });
    std::thread b([&] { for (int i = 0; i < 1000; ++i) blocker.Publish(8); });
    a.join();
    b.join();
    CHECK(counts.size() == 2006 && counts.back() == 2006);

    auto manager = BlockerManager::Instance();
    auto capture = std::shared_ptr<int>(new int(0), [manager](int* ptr) {
        manager->Unsubscribe<int>("local", "reset");
        delete ptr;
    });
    CHECK(manager->Subscribe<int>("local", 1, "reset", [capture](const auto&) {}));
    capture.reset();
    manager->Reset();
    CHECK(!manager->GetBlocker<int>("local"));
    return 0;
}
