#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cmw/init.h>
#include <cmw/transport/shm/zero_copy.h>

#include "../benchmark/transport_control.h"

namespace {
using namespace std::chrono_literals;
using cmw_bench::Control;
using hnu::cmw::Node;
using hnu::cmw::config::OptionalMode;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::transport::ReadableLoan;
using Clock = std::chrono::steady_clock;

constexpr size_t kBytes = 24 * 1024;  // 128 slots in the 128 KiB size class.
constexpr uint64_t kSlots = 128;
constexpr uint64_t kFrames = 2 * kSlots + 1;
constexpr uint64_t kMessages = 12;

struct Frame {
    uint64_t number, segment, offset;
};

// Linux exposes a SysV segment ID in the inode column of /proc/self/maps.
// Compare the backing bytes across processes, never their virtual addresses.
bool Locate(const uint8_t* data, Frame* frame) {
    std::ifstream maps("/proc/self/maps");
    const auto address = reinterpret_cast<uintptr_t>(data);
    std::string line;
    while (std::getline(maps, line)) {
        if (line.find("/SYSV") == std::string::npos) continue;
        unsigned long begin, end, offset, inode;
        char perms[5];
        if (std::sscanf(line.c_str(), "%lx-%lx %4s %lx %*s %lu",
                        &begin, &end, perms, &offset, &inode) == 5 &&
            perms[3] == 's' && begin <= address && address < end && kBytes <= end - address) {
            frame->segment = inode;
            frame->offset = offset + address - begin;
            return true;
        }
    }
    return false;
}

std::string Payload(uint64_t number) {
    if (!number) return "probe";
    std::string bytes(number % 2 ? 257 : 65536, '\0');
    for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = static_cast<char>(i + number);
    return bytes;
}

template <typename Lookup>
void Discover(const RoleAttributes& attr, pid_t remote, Lookup lookup) {
    const auto deadline = Clock::now() + 6s;
    std::vector<RoleAttributes> peers;
    do {
        lookup(&peers);
        if (!peers.empty()) break;
        std::this_thread::sleep_for(10ms);
    } while (Clock::now() < deadline);
    if (peers.size() != 1 || peers[0].process_id != remote ||
        peers[0].node_name != "node_test_" + std::to_string(remote) ||
        peers[0].channel_name != attr.channel_name || peers[0].transport_mode != attr.transport_mode) {
        throw std::runtime_error("missing peer or incorrect process/channel/transport in discovery");
    }
}

bool Publish(Node& node, const RoleAttributes& attr, pid_t remote, Control& peer) {
    const bool loaned = attr.transport_mode == OptionalMode::SHM_ZERO_COPY;
    auto pub = loaned ? nullptr : node.CreatePublisher<std::string>(attr);
    auto image = loaned ? node.CreateZeroCopyPublisher(attr) : nullptr;
    if (!pub && !image) return false;
    Discover(attr, remote, [&](auto* roles) {
        if (image) image->GetSubscribers(roles);
        else pub->GetSubscribers(roles);
    });
    if (peer.Read(7000) != "ready") return false;
    if (attr.transport_mode == OptionalMode::RTPS) {
        // Topology matching can precede the volatile RTPS data channel.
        const auto end = Clock::now() + 4s;
        do {
            if (Clock::now() >= end || !pub->Publish(Payload(0))) return false;
        } while (!peer.Wait(50));
        if (peer.Read() != "0") return false;
    }
    uint64_t segment = 0;
    std::vector<uint64_t> slots;
    for (uint64_t n = 1; n <= (loaned ? kFrames : kMessages); ++n) {
        if (image) {
            auto loan = image->Loan(kBytes);
            Frame frame{n, 0, 0};
            if (!loan || loan.size() != kBytes || !Locate(loan.data(), &frame)) return false;
            if (n == 1) segment = frame.segment;
            if (frame.segment != segment) return false;
            if (n <= kSlots) {
                if (std::find(slots.begin(), slots.end(), frame.offset) != slots.end()) return false;
                slots.push_back(frame.offset);
            } else if (frame.offset != slots[(n - 1) % kSlots]) {
                return false;
            }
            std::memcpy(loan.data(), &frame, sizeof(frame));
            for (size_t i = sizeof(frame); i < kBytes; ++i) loan.data()[i] = uint8_t(i + n);
            if (!image->Publish(std::move(loan))) return false;
        } else if (!pub->Publish(Payload(n))) {
            return false;
        }
        // Node's default pending queue retains only one sample. Never retry data.
        if (peer.Read(3000) != std::to_string(n)) return false;
    }
    peer.Send("done");
    return peer.Read(3000) == "complete";
}

struct Inbox {
    bool Accept(const std::string& data) {
        if (data == "probe") {
            probed = true;
            return true;
        }
        return data == Payload(++count);
    }

    bool Accept(const ReadableLoan& loan) {
        Frame sent{}, here{};
        if (loan.size() != kBytes || !Locate(loan.data(), &here)) return false;
        std::memcpy(&sent, loan.data(), sizeof(sent));
        if (sent.number != ++count || sent.segment != here.segment || sent.offset != here.offset) {
            return false;
        }
        for (size_t i = sizeof(sent); i < kBytes; ++i) {
            if (loan.data()[i] != uint8_t(i + count)) return false;
        }
        return true;
    }

    std::mutex mutex;
    std::condition_variable changed;
    uint64_t count = 0;
    bool probed = false, invalid = false;
};

bool Subscribe(Node& node, const RoleAttributes& attr, pid_t remote, Control& peer) {
    auto inbox = std::make_shared<Inbox>();
    auto receive = [inbox](const auto& msg) {
        std::lock_guard<std::mutex> lock(inbox->mutex);
        if (!msg || !inbox->Accept(*msg)) inbox->invalid = true;
        inbox->changed.notify_one();
    };
    const bool loaned = attr.transport_mode == OptionalMode::SHM_ZERO_COPY;
    auto sub = loaned ? nullptr : node.CreateSubscriber<std::string>(attr, receive);
    auto image = loaned ? node.CreateZeroCopySubscriber(attr, receive) : nullptr;
    if (!sub && !image) return false;
    Discover(attr, remote, [&](auto* roles) {
        if (image) image->GetPublishers(roles);
        else sub->GetPublishers(roles);
    });
    peer.Send("ready");
    const uint64_t total = loaned ? kFrames : kMessages;
    for (uint64_t n = attr.transport_mode == OptionalMode::RTPS ? 0 : 1; n <= total; ++n) {
        std::unique_lock<std::mutex> lock(inbox->mutex);
        if (!inbox->changed.wait_for(lock, 7s, [&] {
                return inbox->invalid || (n ? inbox->count >= n : inbox->probed);
            }) || inbox->invalid) {
            std::cerr << "Missing or invalid Node sample at " << n << '\n';
            return false;
        }
        lock.unlock();
        peer.Send(std::to_string(n));
    }
    if (peer.Read(3000) != "done") return false;
    std::this_thread::sleep_for(10ms);  // Observe any trailing duplicate.
    std::lock_guard<std::mutex> lock(inbox->mutex);
    if (inbox->invalid || inbox->count != total) return false;
    peer.Send("complete");
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    const std::string mode = argc == 2 ? argv[1] : "";
    RoleAttributes attr;
    if (mode == "rtps") attr.transport_mode = OptionalMode::RTPS;
    else if (mode == "shm") attr.transport_mode = OptionalMode::SHM;
    else if (mode == "shm_zero_copy") attr.transport_mode = OptionalMode::SHM_ZERO_COPY;
    else return 2;
    const pid_t parent = getpid();
    attr.channel_name = "/cmw/test/node/" + mode + "/" + std::to_string(parent) + "/" +
                        std::to_string(Clock::now().time_since_epoch().count());
    int fds[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) return 1;
    // Fork before Init, discovery, scheduler threads or any SHM mappings.
    const pid_t child = fork();
    if (child < 0) return 1;
    close(fds[child ? 1 : 0]);
    bool ok = false;
    try {
        Control peer(fds[child ? 0 : 1]);
        if (hnu::cmw::Init(child ? "node_writer" : "node_reader")) {
            auto node = hnu::cmw::CreateNode("node_test_" + std::to_string(getpid()));
            ok = node && (child ? Publish(*node, attr, child, peer)
                                : Subscribe(*node, attr, parent, peer));
        }
    } catch (const std::exception& e) {
        std::cerr << mode << " Node test failed: " << e.what() << '\n';
    }
    hnu::cmw::Clear();
    if (!child) _exit(ok ? 0 : 1);
    const auto deadline = Clock::now() + 4s;
    do {
        int status = 0;
        const auto result = waitpid(child, &status, WNOHANG);
        if (result == child) return ok && WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
        if (result < 0 && errno != EINTR) return 1;
        std::this_thread::sleep_for(5ms);
    } while (Clock::now() < deadline);
    kill(child, SIGKILL);
    while (waitpid(child, nullptr, 0) < 0 && errno == EINTR) {}
    return 1;
}
