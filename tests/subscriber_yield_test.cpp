#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>
#include <unistd.h>

#include <cmw/init.h>
#include <cmw/task/task.h>

namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;

bool Run() {
    const auto id = std::to_string(getpid());
    const auto channel = "/cmw/test/yield/" + id;
    auto node = CreateNode("yield_" + id);
    if (!node) return false;
    auto pub = node->CreatePublisher<uint64_t>(channel, SHM);
    SubscriberConfig config;
    config.channel_name = channel;
    config.transport_mode = SHM;
    auto step = std::make_shared<std::atomic<int>>(0);
    auto sub = node->CreateSubscriber<uint64_t>(config, [step](const auto& sample) {
        *step = 1;
        Yield();
        *step = 2;
        Yield();
        *step = *sample == 42 ? 3 : -1;
    });
    if (!pub || !sub || !pub->Publish(uint64_t{42})) return false;

    // No probe or second message can wake a callback stuck in DATA_WAIT.
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (*step != 3 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    sub->Shutdown();
    const auto stats = sub->GetPendingQueueStats();
    if (*step == 3 && stats.received == 1 && stats.dequeued == 1) return true;
    std::cerr << "Callback stopped at step " << *step << " after "
              << stats.received << " message(s)\n";
    return false;
}
}  // namespace

int main() {
    if (!hnu::cmw::Init("cmw_subscriber_yield_test")) return 1;
    const bool ok = Run();
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
