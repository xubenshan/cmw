#include <cmw/common/log.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <dirent.h>
#include <fstream>
#include <set>
#include <thread>
#include <unistd.h>
#include <vector>

int main() {
    char dir[] = "/tmp/cmw-logger-XXXXXX";
    if (!mkdtemp(dir)) return 1;
    const std::string path = std::string(dir) + "/messages.log";
    constexpr int kThreads = 8, kRecords = 250;
    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> workers;
    std::vector<Logger*> instances(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        workers.emplace_back([&, i] {
            instances[i] = Logger::Instance();
            ++ready;
            while (!start.load()) std::this_thread::yield();
            for (int j = 0; j < kRecords; ++j) {
                const int id = i * kRecords + j;
                if (j % 2) {
                    AINFO << "record=" << id;
                } else {
                    log_info("record=%d", id);
                }
                if (j % 23 == 0) {
                    instances[i]->level(Logger::LOG_INFO);
                    instances[i]->console(false);
                    instances[i]->max(4096);
                }
            }
        });
    }
    while (ready.load() != kThreads) std::this_thread::yield();
    auto* logger = Logger::Instance();
    logger->console(false);
    logger->level(Logger::LOG_INFO);
    logger->max(4096);
    logger->open(path);
    ADEBUG << "filtered";
    start = true;
    for (auto& worker : workers) worker.join();
    for (auto* instance : instances) if (instance != logger) return 2;
    logger->close();
    logger->open(path);
    log_info("record=%d", kThreads * kRecords);
    logger->close();

    std::set<std::string> expected;
    for (int i = 0; i <= kThreads * kRecords; ++i) {
        expected.insert("record=" + std::to_string(i));
    }
    DIR* files = opendir(dir);
    if (!files) return 3;
    int count = 0;
    bool valid = true;
    while (auto* entry = readdir(files)) {
        if (entry->d_name[0] == '.') continue;
        ++count;
        const std::string name = std::string(dir) + "/" + entry->d_name;
        std::ifstream file(name);
        std::string line;
        while (std::getline(file, line)) {
            auto pos = line.find(" record=");
            if (line.find(" INFO ") != 19 || pos == std::string::npos ||
                !expected.erase(line.substr(pos + 1))) valid = false;
        }
        if (!file.eof() || std::remove(name.c_str()) != 0) valid = false;
    }
    closedir(files);
    if (rmdir(dir) || count < 3 || !valid || !expected.empty()) {
        std::cerr << "rotated files=" << count << ", missing=" << expected.size() << '\n';
        return 4;
    }
    return 0;
}
