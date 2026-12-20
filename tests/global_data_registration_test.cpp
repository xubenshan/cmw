#include <atomic>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <cmw/common/global_data.h>

namespace {
using hnu::cmw::common::GlobalData;

bool RegisterAndCheck(const std::string& name) {
    const auto id = GlobalData::GenerateHashId(name);
    return GlobalData::RegisterChannel(name) == id &&
           GlobalData::RegisterNode(name) == id &&
           GlobalData::RegisterTaskName(name) == id &&
           GlobalData::GetChannelById(id) == name &&
           GlobalData::GetTaskNameById(id) == name;
}
}  // namespace

int main() {
    const std::string shared = "/cmw/test/registration/shared_name";
    const auto id = GlobalData::RegisterNode(shared);
    if (!GlobalData::GetChannelById(id).empty() || !GlobalData::GetTaskNameById(id).empty()) {
        std::cerr << "node registration changed a different registry\n";
        return 1;
    }

    // More distinct names than buckets in any registry. Interleave inserts
    // into those buckets with repeated registrations and lookups of one name.
    constexpr int kNames = 1024;
    constexpr int kWorkers = 8;
    std::vector<std::string> names;
    for (int i = 0; i < kNames; ++i) names.push_back(shared + "/" + std::to_string(i));
    std::atomic<int> ready{0};
    std::atomic<bool> ok{true};
    std::vector<std::thread> workers;
    for (int i = 0; i < kWorkers; ++i) {
        workers.emplace_back([&, i] {
            ++ready;
            while (ready.load() < kWorkers) std::this_thread::yield();
            for (int j = 0; j < kNames; ++j) {
                const auto& name = names[(j + i * (kNames / kWorkers)) % kNames];
                if (!RegisterAndCheck(shared) || !RegisterAndCheck(name)) {
                    ok = false;
                    return;
                }
            }
        });
    }
    for (auto& worker : workers) worker.join();
    if (!ok || GlobalData::RegisterNode(shared) != id) {
        std::cerr << "concurrent registration changed a name or ID\n";
        return 1;
    }
    return 0;
}
