#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/transport/transport.h>

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using hnu::cmw::common::GlobalData;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::ReadableLoan;
using hnu::cmw::transport::Transport;

struct Frame {
    uint64_t number;
    uint64_t shmid;
    uint64_t offset;
};

// A 192 x 128 grayscale image falls in the 128-slot size class.
constexpr size_t kBytes = sizeof(Frame) + 192 * 128;
constexpr uint64_t kCapacity = 128;
constexpr uint64_t kFrames = 3 * kCapacity + 1;
constexpr int kAbandoned = 23;
const auto deadline = Clock::now() + 12s;

// Linux exposes the SysV shmid in the inode column. Compare the backing
// segment and byte offset, since virtual addresses only belong to one process.
bool Locate(const uint8_t* data, Frame* frame) {
    const auto address = reinterpret_cast<uintptr_t>(data);
    std::ifstream maps("/proc/self/maps");
    std::string row;
    while (std::getline(maps, row)) {
        if (row.find("/SYSV") == std::string::npos) continue;
        unsigned long begin, end, offset, inode;
        char mode[5];
        if (std::sscanf(row.c_str(), "%lx-%lx %4s %lx %*s %lu",
                        &begin, &end, mode, &offset, &inode) == 5 &&
            mode[3] == 's' && begin <= address && address < end && kBytes <= end - address) {
            frame->shmid = inode;
            frame->offset = offset + address - begin;
            return true;
        }
    }
    return false;
}

RoleAttributes Attributes(const std::string& channel) {
    RoleAttributes attr{};
    attr.channel_name = channel;
    attr.channel_id = GlobalData::RegisterChannel(channel);
    attr.host_ip = GlobalData::Instance()->HostIp();
    attr.process_id = getpid();
    attr.node_name = "zero_copy_" + std::to_string(getpid());
    attr.node_id = GlobalData::RegisterNode(attr.node_name);
    return attr;
}

bool CheckFrame(const ReadableLoan& loan, uint64_t number) {
    Frame sent{}, received{};
    const auto* bytes = loan.data();
    if (loan.size() != kBytes || !Locate(bytes, &received)) return false;
    std::memcpy(&sent, bytes, sizeof(sent));
    if (sent.number != number || sent.shmid != received.shmid ||
        sent.offset != received.offset) return false;
    for (size_t i = sizeof(Frame); i < kBytes; ++i) {
        if (bytes[i] != static_cast<uint8_t>(i + number)) return false;
    }
    return true;
}

bool Receive(const RoleAttributes& attr, int ready, bool abandon) {
    auto* transport = Transport::Instance();
    auto other = abandon ? transport->CreateZeroCopyTransmitter(attr) : nullptr;
    if (abandon && !other) return false;
    uint64_t next = 0;
    std::promise<void> done;
    auto complete = done.get_future();
    auto rx = transport->CreateZeroCopyReceiver(attr,
        [&](const std::shared_ptr<const ReadableLoan>& msg, const MessageInfo& info,
            const RoleAttributes&) {
            if (!msg || next >= kFrames || info.seq_num() != next + 1 || !CheckFrame(*msg, next)) {
                std::cerr << "Invalid zero-copy frame or backing block at " << next << '\n';
                _exit(2);
            }
            if (abandon) {
                // Die with both a pinned incoming frame and an uncommitted
                // outgoing frame. The survivor must never observe this data.
                auto pending = other->Loan(kBytes);
                if (!pending || pending.size() != kBytes) _exit(3);
                std::memset(pending.data(), 0xff, kBytes);
                _exit(kAbandoned);
            }
            if (++next == kFrames) done.set_value();
        });
    if (!rx || write(ready, "R", 1) != 1) return false;
    close(ready);
    return complete.wait_until(deadline) == std::future_status::ready;
}

struct Child {
    pid_t pid = -1;

    bool Wait(int expected) {
        while (Clock::now() < deadline) {
            int status;
            const auto result = waitpid(pid, &status, WNOHANG);
            if (result == pid) {
                pid = -1;
                if (WIFEXITED(status) && WEXITSTATUS(status) == expected) return true;
                std::cerr << "Unexpected zero-copy child status " << status << '\n';
                return false;
            }
            if (result < 0 && errno != EINTR) return false;
            std::this_thread::sleep_for(2ms);
        }
        std::cerr << "Zero-copy child timed out\n";
        return false;
    }

    ~Child() {
        if (pid <= 0) return;
        kill(pid, SIGKILL);
        while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
    }
};

bool Publish(const RoleAttributes& attr, Child& abandoned, Child& survivor) {
    auto tx = Transport::Instance()->CreateZeroCopyTransmitter(attr);
    if (!tx) return false;
    hnu::cmw::transport::Identity sender;
    Frame first{};
    for (uint64_t n = 0; n < kFrames; ++n) {
        auto loan = tx->Loan(kBytes);
        Frame frame{n, 0, 0};
        if (!loan || loan.size() != kBytes) return false;
        auto* bytes = loan.data();
        if (!Locate(bytes, &frame)) return false;
        if (!n) first = frame;
        if (n % kCapacity == 0 &&
            (frame.shmid != first.shmid || frame.offset != first.offset)) return false;
        std::memcpy(bytes, &frame, sizeof(frame));
        for (size_t i = sizeof(Frame); i < kBytes; ++i) {
            bytes[i] = static_cast<uint8_t>(i + n);
        }
        if (!tx->Publish(std::move(loan), MessageInfo(sender, n + 1))) return false;
        if (!n && !abandoned.Wait(kAbandoned)) return false;
    }
    return survivor.Wait(0);
}

}  // namespace

int main() {
    const auto channel = "/cmw/test/zero_copy/" + std::to_string(getpid()) + "/" +
                         std::to_string(Clock::now().time_since_epoch().count());
    Child survivor, abandoned;
    int ready[2];
    if (pipe(ready) != 0) return 1;
    // Fork before creating any CMW threads or inheritable queue leases.
    for (Child* child : {&survivor, &abandoned}) {
        child->pid = fork();
        if (child->pid < 0) return 1;
        if (child->pid == 0) {
            close(ready[0]);
            const bool ok = hnu::cmw::Init("cmw_zero_copy_reader") &&
                            Receive(Attributes(channel), ready[1], child == &abandoned);
            hnu::cmw::Clear();
            _exit(ok ? 0 : 1);
        }
    }
    close(ready[1]);
    pollfd signal{ready[0], POLLIN, 0};
    for (int count = 0; count < 2;) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
        if (left.count() <= 0) return 1;
        const int rc = poll(&signal, 1, static_cast<int>(left.count()));
        if (rc < 0 && errno == EINTR) continue;
        char token;
        if (rc <= 0 || read(ready[0], &token, 1) != 1 || token != 'R') return 1;
        ++count;
    }
    close(ready[0]);
    const bool ok = hnu::cmw::Init("cmw_zero_copy_writer") &&
                    Publish(Attributes(channel), abandoned, survivor);
    hnu::cmw::Clear();
    if (!ok) std::cerr << "Cross-process zero-copy delivery failed\n";
    return ok ? 0 : 1;
}
