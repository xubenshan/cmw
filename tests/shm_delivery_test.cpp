#include <array>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>
#include <cmw/transport/transport.h>

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using hnu::cmw::common::GlobalData;
using hnu::cmw::config::OptionalMode;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::serialize::DataStream;
using hnu::cmw::serialize::Serializable;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::Transport;

// Even after the slow reader exits on frame 1, the survivor must receive
// multiple complete rotations of the small-message queue.
constexpr uint64_t kCapacity = 512;
constexpr uint64_t kCount = 3 * kCapacity;
constexpr uint64_t kCrashSequence = 1;
static_assert(kCount - kCrashSequence > kCapacity, "must wrap after reader exit");
constexpr int kReaderExit = 23;
const auto deadline = Clock::now() + 10s;
enum Role { Fast, Slow, Writer };

struct Sample : Serializable {
    uint64_t sequence = 0;
    std::string payload;
    SERIALIZE(sequence, payload)
};

std::string Payload(uint64_t sequence) {
    std::string bytes(64 + sequence % 37, static_cast<char>(sequence % 251));
    bytes[13] = '\0';
    return bytes + std::to_string(sequence);
}

RoleAttributes Attributes(const std::string& channel) {
    RoleAttributes attr{};
    attr.qos_profile.reliability = hnu::cmw::config::RELIABILITY_RELIABLE;
    attr.channel_name = channel;
    attr.channel_id = GlobalData::RegisterChannel(channel);
    attr.host_name = GlobalData::Instance()->HostName();
    attr.host_ip = GlobalData::Instance()->HostIp();
    attr.process_id = GlobalData::Instance()->ProcessId();
    attr.node_name = "shm_delivery_" + std::to_string(getpid());
    attr.node_id = GlobalData::RegisterNode(attr.node_name);
    return attr;
}

// The control sockets carry only startup, crash and shutdown barriers.
bool Signal(int fd, char token) {
    return send(fd, &token, 1, MSG_NOSIGNAL) == 1;
}

bool Await(int fd, char token) {
    pollfd peer{fd, POLLIN, 0};
    while (true) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - Clock::now());
        if (left.count() < 0) break;
        const int rc = poll(&peer, 1, static_cast<int>(left.count()) + 1);
        if (rc < 0 && errno == EINTR) continue;
        char actual;
        if (rc > 0 && recv(fd, &actual, 1, 0) == 1 && actual == token) return true;
        break;
    }
    std::cerr << "SHM control barrier failed: " << token << '\n';
    return false;
}

bool Publish(int fd, const RoleAttributes& attr, bool crash) {
    auto tx = Transport::Instance()->CreateTransmitter<Sample>(attr, OptionalMode::SHM);
    if (!tx) return false;
    for (uint64_t i = 0; i <= kCount; ++i) {
        auto msg = std::make_shared<Sample>();
        msg->sequence = i;
        msg->payload = Payload(i);
        if (!tx->Transmit(msg)) {
            std::cerr << "SHM write failed at " << i << '\n';
            return false;
        }
        // Both registered readers must see the probe before the unpaced burst.
        if (i == 0 && !Await(fd, 'B')) return false;
        if (crash && i == kCrashSequence && !Await(fd, 'C')) return false;
    }
    // Keep the publisher alive until all surviving readers have exited.
    return Signal(fd, 'D') && Await(fd, 'Q');
}

bool Receive(int fd, const RoleAttributes& attr, Role role, bool crash) {
    std::mutex mutex;
    std::condition_variable changed;
    uint64_t next = 0;
    bool valid = true;
    auto on_message = [&](const std::shared_ptr<Sample>& msg, const MessageInfo& info,
                          const RoleAttributes&) {
        std::lock_guard<std::mutex> lock(mutex);
        if (!valid) return;
        if (!msg || next > kCount || msg->sequence != next ||
            msg->payload != Payload(next) || info.seq_num() != next + 1) {
            std::cerr << "SHM reader " << role << " expected " << next
                      << ", received " << (msg ? std::to_string(msg->sequence) : "null")
                      << ", transport sequence " << info.seq_num() << '\n';
            valid = false;
        } else {
            if (next == 0) valid = Signal(fd, 'P');
            if (role == Slow && next != 0) {
                // Exercise a process dying inside dispatch, without destructors.
                if (crash && next == kCrashSequence) _exit(kReaderExit);
                std::this_thread::sleep_for(next == 1 ? 50ms : 100us);
            }
            ++next;
        }
        if (!valid || next > kCount) changed.notify_one();
    };
    auto rx = Transport::Instance()->CreateReceiver<Sample>(attr, on_message, OptionalMode::SHM);
    if (!rx || !Signal(fd, 'R')) return false;
    {
        std::unique_lock<std::mutex> lock(mutex);
        if (!changed.wait_until(lock, deadline, [&] { return !valid || next > kCount; })) {
            std::cerr << "SHM reader " << role << " timed out at " << next << '\n';
            valid = false;
        }
        // Leave the listener active briefly to catch queued trailing duplicates.
        if (valid) changed.wait_for(lock, 25ms, [&] { return !valid; });
    }
    rx.reset();
    return valid && next == kCount + 1;
}

// Publish again from the first callback, then attach a second
// listener while the dispatcher still has an unread frame.
bool Concurrent(const RoleAttributes& attr) {
    auto* transport = Transport::Instance();
    auto tx = transport->CreateTransmitter<Sample>(attr, OptionalMode::SHM);
    if (!tx) return false;
    auto send = [&](uint64_t n) {
        auto msg = std::make_shared<Sample>();
        msg->sequence = n;
        msg->payload = Payload(n);
        return tx->Transmit(msg);
    };

    std::promise<bool> joined, done;
    auto ready = joined.get_future();
    auto complete = done.get_future();
    std::array<bool, kCount + 1> seen{};
    uint64_t received = 0, original = 0;
    bool valid = true;
    auto late = [&](const std::shared_ptr<Sample>& msg, const MessageInfo& info,
                    const RoleAttributes&) {
        const auto n = msg->sequence;
        if (!n || n > kCount || seen[n] || msg->payload != Payload(n) ||
            info.seq_num() != received + 3) valid = false;
        else seen[n] = true;
        if (++received == kCount) done.set_value(valid && original == kCount + 2);
    };
    std::shared_ptr<hnu::cmw::transport::Receiver<Sample>> second;
    auto first = transport->CreateReceiver<Sample>(attr,
        [&](const std::shared_ptr<Sample>&, const MessageInfo& info, const RoleAttributes&) {
            if (info.seq_num() != ++original) valid = false;
            if (original == 1) {
                if (send(0)) second = transport->CreateReceiver<Sample>(attr, late, OptionalMode::SHM);
                joined.set_value(static_cast<bool>(second));
            }
        }, OptionalMode::SHM);
    if (!first || !send(0) || ready.wait_until(deadline) != std::future_status::ready ||
        !ready.get()) return false;

    auto publish = [&](uint64_t start) {
        for (uint64_t n = start; n <= kCount; n += 2) {
            if (!send(n)) return false;
        }
        return true;
    };
    auto odd = std::async(std::launch::async, publish, 1);
    if (!publish(2) || !odd.get()) return false;
    return complete.wait_until(deadline) == std::future_status::ready && complete.get();
}

struct Child {
    pid_t pid = -1;
    int fd = -1;
    bool reaped = false;

    bool Wait(int expected) {
        while (Clock::now() < deadline) {
            int status = 0;
            const auto result = waitpid(pid, &status, WNOHANG);
            if (result == pid) {
                reaped = true;
                if (WIFEXITED(status) && WEXITSTATUS(status) == expected) return true;
                std::cerr << "SHM child " << pid << " unexpected status " << status << '\n';
                return false;
            }
            if (result < 0 && errno != EINTR) return false;
            std::this_thread::sleep_for(2ms);
        }
        std::cerr << "SHM child " << pid << " did not exit\n";
        return false;
    }

    ~Child() {
        if (fd >= 0) close(fd);
        if (pid > 0 && !reaped) {
            kill(pid, SIGKILL);
            while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
        }
    }
};

using Children = std::array<Child, 3>;

bool Run(const std::string& channel, bool crash) {
    Children workers{};
    // The watchdog process never initializes CMW. It can reap a stuck writer
    // as well as a stuck reader, and never forks with CMW threads running.
    for (Role role : {Fast, Slow, Writer}) {
        int pair[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) != 0) return false;
        auto& worker = workers[role];
        worker.pid = fork();
        if (worker.pid == 0) {
            close(pair[0]);
            for (const auto& sibling : workers) {
                if (sibling.fd >= 0) close(sibling.fd);
            }
            const char* names[] = {"cmw_shm_fast", "cmw_shm_slow", "cmw_shm_writer"};
            bool ok = hnu::cmw::Init(names[role]);
            if (ok) {
                const auto attr = Attributes(channel);
                ok = role == Writer ? Publish(pair[1], attr, crash)
                                    : Receive(pair[1], attr, role, crash);
            }
            hnu::cmw::Clear();
            close(pair[1]);
            _exit(ok ? 0 : 1);
        }
        close(pair[1]);
        worker.fd = pair[0];
        if (worker.pid < 0 || (role != Writer && !Await(worker.fd, 'R'))) return false;
    }
    auto& tx = workers[Writer];
    if (!Await(workers[Fast].fd, 'P') || !Await(workers[Slow].fd, 'P') ||
        !Signal(tx.fd, 'B')) return false;
    // waitpid must observe the exact _exit status before the writer resumes.
    // The next 1535 writes cannot race ahead of the simulated reader death.
    if (crash && (!workers[Slow].Wait(kReaderExit) || !Signal(tx.fd, 'C'))) return false;
    if (!Await(tx.fd, 'D') || !workers[Fast].Wait(0) ||
        (!crash && !workers[Slow].Wait(0))) return false;
    return Signal(tx.fd, 'Q') && tx.Wait(0);
}

}  // namespace

int main(int argc, char** argv) {
    const bool crash = argc == 2 && std::string(argv[1]) == "reader-exit";
    const bool concurrent = argc == 2 && std::string(argv[1]) == "concurrent";
    if (argc != 1 && !crash && !concurrent) {
        std::cerr << "usage: shm_delivery_test [reader-exit|concurrent]\n";
        return 2;
    }
    const auto channel = "/cmw/test/shm/delivery/" + std::to_string(getpid()) + "/" +
                         std::to_string(Clock::now().time_since_epoch().count());
    if (concurrent) {
        const bool ok = hnu::cmw::Init("cmw_shm_concurrent") && Concurrent(Attributes(channel));
        hnu::cmw::Clear();
        return ok ? 0 : 1;
    }
    const bool ok = Run(channel, crash);
    if (ok) std::cout << (crash ? 1 : 2) << " reader(s) received " << kCount << " messages each\n";
    return ok ? 0 : 1;
}
