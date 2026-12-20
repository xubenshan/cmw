#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <sys/wait.h>
#include <unistd.h>

#include <cmw/common/util.h>
#include <cmw/transport/message/message_info.h>
#include <cmw/transport/shm/shm_queue.h>

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using hnu::cmw::transport::Identity;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::ShmQueue;

#define CHECK(condition)                                                        \
    do {                                                                        \
        if (!(condition)) {                                                     \
            std::cerr << __FILE__ << ':' << __LINE__ << " failed " #condition   \
                      << '\n';                                                  \
            return false;                                                       \
        }                                                                       \
    } while (false)

constexpr uint64_t kHost = 1;
constexpr uint64_t kCapacity = 512;
constexpr size_t kSmall = 64;

uint64_t Channel(const std::string& name) {
    return hnu::cmw::common::Hash("/cmw/test/shm/queue/" + name + "/" +
        std::to_string(getpid()) + "/" + std::to_string(Clock::now().time_since_epoch().count()));
}

std::string Payload(uint64_t sequence, size_t size) {
    std::string bytes(size, static_cast<char>(sequence % 251));
    const auto label = std::to_string(sequence);
    bytes.replace(0, label.size(), label);
    bytes[label.size()] = '\0';
    return bytes;
}

MessageInfo Metadata(uint64_t sequence) {
    Identity sender(false), spare(false);
    sender.set_data("sender-1");
    spare.set_data("spare-id");
    MessageInfo info(sender, (uint64_t{1} << 40) + sequence);
    info.set_spare_id(spare);
    return info;
}

bool Write(ShmQueue& writer, uint64_t sequence, size_t size = kSmall) {
    const auto bytes = Payload(sequence, size);
    return writer.Write(bytes.data(), bytes.size(), Metadata(sequence));
}

bool Expect(ShmQueue& reader, uint64_t sequence, size_t size = kSmall) {
    std::string bytes;
    MessageInfo actual;
    const auto expected = Metadata(sequence);
    if (!reader.Read(&bytes, &actual) || bytes != Payload(sequence, size) ||
        actual.seq_num() != expected.seq_num() || !(actual.sender_id() == expected.sender_id()) ||
        !(actual.spare_id() == expected.spare_id())) {
        std::cerr << "SHM payload or metadata mismatch at sequence " << sequence << '\n';
        return false;
    }
    return true;
}

bool Empty(ShmQueue& reader) {
    std::string bytes;
    MessageInfo info;
    return !reader.Read(&bytes, &info);
}

// Wait for the worker to start before checking that its write is blocked.
std::future<bool> StartWrite(ShmQueue& writer, uint64_t sequence, size_t size) {
    std::promise<void> started;
    auto ready = started.get_future();
    auto result = std::async(std::launch::async,
        [&writer, sequence, size, signal = std::move(started)]() mutable {
            const auto bytes = Payload(sequence, size);
            signal.set_value();
            return writer.Write(bytes.data(), bytes.size(), Metadata(sequence));
        });
    ready.get();
    return result;
}

bool CheckRestart() {
    const auto channel = Channel("restart");
    const pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        auto writer = ShmQueue::Open(kHost, channel, false);
        auto reader = ShmQueue::Open(kHost, channel, true);
        _exit(writer && reader && Write(*writer, 1) ? 0 : 1);
    }
    int status = 0;
    CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0);
    auto reader = ShmQueue::Open(kHost, channel, true);
    auto writer = ShmQueue::Open(kHost, channel, false);
    CHECK(reader && writer && Empty(*reader));
    CHECK(!writer->Write("x", hnu::cmw::transport::ShmConf::MaxMessageSize() + 1, Metadata(2)));
    CHECK(Write(*writer, 3));
    writer.reset();  // The last sender can exit before the first reader attaches.
    CHECK(Expect(*reader, 3) && Empty(*reader));
    return true;
}

bool CheckFullQueue() {
    const auto channel = Channel("full");
    auto reader = ShmQueue::Open(kHost, channel, true);
    auto writer = ShmQueue::Open(kHost, channel, false);
    CHECK(reader && writer);
    for (uint64_t i = 1; i <= kCapacity; ++i) CHECK(Write(*writer, i));

    const auto start = Clock::now();
    CHECK(!Write(*writer, kCapacity + 1));
    const auto elapsed = Clock::now() - start;
    CHECK(elapsed >= 750ms && elapsed < 2500ms);

    // Only the first slot can be reused. The rejected write must never appear.
    CHECK(Expect(*reader, 1));
    CHECK(Write(*writer, kCapacity + 2));
    for (uint64_t i = 2; i <= kCapacity; ++i) CHECK(Expect(*reader, i));
    CHECK(Expect(*reader, kCapacity + 2));
    CHECK(Empty(*reader));
    return true;
}

bool CheckJoinAndLeave() {
    const auto channel = Channel("join");
    auto writer = ShmQueue::Open(kHost, channel, false);
    CHECK(writer);
    // An absent subscriber cannot hold up the writer, even across a full wrap.
    for (uint64_t i = 1; i <= kCapacity + 1; ++i) CHECK(Write(*writer, i));
    auto reader = ShmQueue::Open(kHost, channel, true);
    CHECK(reader && Empty(*reader));
    CHECK(Write(*writer, 1000) && Expect(*reader, 1000));

    for (uint64_t i = 1; i <= kCapacity; ++i) CHECK(Write(*writer, 1000 + i));
    auto pending = StartWrite(*writer, 2000, kSmall);
    CHECK(pending.wait_for(50ms) == std::future_status::timeout);
    reader.reset();
    CHECK(pending.wait_for(750ms) == std::future_status::ready && pending.get());

    reader = ShmQueue::Open(kHost, channel, true);
    CHECK(reader && Empty(*reader));
    CHECK(Write(*writer, 2001) && Expect(*reader, 2001));
    CHECK(Empty(*reader));
    return true;
}

bool CheckGrowth() {
    const auto channel = Channel("grow");
    auto writer = ShmQueue::Open(kHost, channel, false);
    auto reader = ShmQueue::Open(kHost, channel, true);
    CHECK(writer && reader);
    CHECK(Write(*writer, 1) && Write(*writer, 2));

    // Crossing the 16 KiB size class must wait for every old slot to drain.
    constexpr size_t large = 64 * 1024 + 3;
    auto pending = StartWrite(*writer, 3, large);
    CHECK(pending.wait_for(50ms) == std::future_status::timeout);
    CHECK(Expect(*reader, 1));
    CHECK(pending.wait_for(50ms) == std::future_status::timeout);
    CHECK(Expect(*reader, 2));
    CHECK(pending.wait_for(750ms) == std::future_status::ready && pending.get());
    CHECK(Expect(*reader, 3, large));
    CHECK(Write(*writer, 4) && Expect(*reader, 4));
    CHECK(Empty(*reader));
    return true;
}

bool CheckConcurrentWriters() {
    const auto channel = Channel("concurrent");
    auto a = ShmQueue::Open(kHost, channel, false);
    auto b = ShmQueue::Open(kHost, channel, false);
    auto first = ShmQueue::Open(kHost, channel, true);
    auto second = ShmQueue::Open(kHost, channel, true);
    CHECK(a && b && first && second);

    constexpr uint64_t per_writer = 3 * kCapacity / 2;
    Identity senders[] = {Identity(false), Identity(false)};
    senders[0].set_data("writer-0");
    senders[1].set_data("writer-1");
    const auto deadline = Clock::now() + 4s;
    std::promise<void> go;
    auto publish = [&, start = go.get_future().share()](ShmQueue* writer, unsigned id) {
        CHECK(start.wait_until(deadline) == std::future_status::ready);
        for (uint64_t n = 1; n <= per_writer; ++n) {
            const auto bytes = Payload(2 * n + id, kSmall);
            CHECK(Clock::now() < deadline);
            CHECK(writer->Write(bytes.data(), bytes.size(), MessageInfo(senders[id], n)));
        }
        return true;
    };

    // Either writer can win each slot, but every reader must see the same merge.
    std::vector<uint64_t> order[2];
    auto consume = [&](ShmQueue* reader, unsigned index) {
        uint64_t count[2]{};
        std::string bytes;
        MessageInfo info;
        while (order[index].size() < 2 * per_writer) {
            CHECK(Clock::now() < deadline);
            if (!reader->Read(&bytes, &info)) {
                std::this_thread::sleep_for(50us);
                continue;
            }
            const unsigned id = info.sender_id() == senders[0] ? 0 : 1;
            CHECK(info.sender_id() == senders[id]);
            CHECK(info.seq_num() == ++count[id] && count[id] <= per_writer);
            const auto tag = 2 * info.seq_num() + id;
            CHECK(bytes == Payload(tag, kSmall));
            order[index].push_back(tag);
        }
        return true;
    };

    auto tx1 = std::async(std::launch::async, publish, a.get(), 0);
    auto tx2 = std::async(std::launch::async, publish, b.get(), 1);
    auto rx = std::async(std::launch::async, consume, first.get(), 0);
    go.set_value();
    CHECK(consume(second.get(), 1) && rx.get() && tx1.get() && tx2.get());
    CHECK(order[0] == order[1] && Empty(*first) && Empty(*second));
    return true;
}

}  // namespace

int main() {
    return CheckRestart() && CheckFullQueue() && CheckJoinAndLeave() && CheckGrowth() &&
           CheckConcurrentWriters() ? 0 : 1;
}
