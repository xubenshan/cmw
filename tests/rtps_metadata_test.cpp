#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <thread>

#include <sys/wait.h>
#include <unistd.h>

#include <cmw/init.h>
#include <cmw/transport/transport.h>

namespace {
using namespace std::chrono_literals;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::transport::Identity;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::Transport;

// Include zero, the reported high-word regression, and signed high words.
constexpr uint64_t kSequences[] = {
    0, (1ULL << 32) + 1234, 1ULL << 63, UINT64_MAX, 0xffffffff00000000ULL, 0,
    0xffffffff00000000ULL,
};
constexpr size_t kCount = sizeof(kSequences) / sizeof(kSequences[0]);

MessageInfo Info(size_t index, uint64_t channel) {
    Identity sender(false), spare(false);
    if (index < kCount - 2) {
        sender.set_data("sender01");
        spare.set_data("spare002");
    }
    MessageInfo expected(sender, kSequences[index]);
    expected.set_spare_id(spare);
    expected.set_channel_id(channel);
    return expected;
}

struct Inbox {
    std::atomic<unsigned> received{0};
    std::atomic<bool> valid{true};
};

// One writer and two readers (same process and separate process) must see
// exactly the same metadata, independent of DDS discovery and sample numbers.
bool Run(const RoleAttributes& attr, pid_t child) {
    auto* transport = Transport::Instance();
    auto inbox = std::make_shared<Inbox>();
    const auto channel = attr.channel_id;
    auto rx = transport->CreateReceiver<uint64_t>(
        attr, [inbox, channel](const auto& sample, const MessageInfo& info, const auto&) {
            if (!sample || *sample >= kCount || info != Info(*sample, channel)) {
                std::cerr << "RTPS metadata mismatch in " << getpid() << ": channel="
                          << info.channel_id() << " sequence=" << info.seq_num() << '\n';
                inbox->valid = false;
                return;
            }
            inbox->received.fetch_or(1u << *sample);
        });
    if (!rx) return false;
    auto tx = child ? transport->CreateTransmitter<uint64_t>(attr) : nullptr;
    if (child && !tx) return false;

    const auto deadline = std::chrono::steady_clock::now() + 5s;
    bool remote_done = false;
    while (inbox->valid && std::chrono::steady_clock::now() < deadline) {
        const bool local_done = inbox->received == ((1u << kCount) - 1);
        if (!child && local_done) return true;
        if (child) {
            if (!remote_done) {
                int status = 0;
                const auto pid = waitpid(child, &status, WNOHANG);
                if (pid < 0 || (pid && (!WIFEXITED(status) || WEXITSTATUS(status)))) return false;
                remote_done = pid == child;
            }
            if (remote_done && local_done) return true;
            // Retry until both readers have matched. The application sequence
            // deliberately repeats while the DDS history sequence advances.
            for (size_t i = 0; i < kCount; ++i) {
                if (!tx->Transmit(std::make_shared<uint64_t>(i), Info(i, channel))) return false;
            }
        }
        std::this_thread::sleep_for(20ms);
    }
    return false;
}
}  // namespace

int main() {
    RoleAttributes attr;
    attr.channel_name = "/cmw/test/rtps_metadata/" + std::to_string(getpid());
    // A caller-specified ID can differ from the topic hash.
    attr.channel_id = 0x10000007bull;
    const auto child = fork();
    if (child < 0) return 1;
    const bool ok = hnu::cmw::Init(child ? "cmw_metadata_local" : "cmw_metadata_remote") &&
                    Run(attr, child);
    hnu::cmw::Clear();
    if (!child) _exit(ok ? 0 : 1);
    if (!ok) waitpid(child, nullptr, 0);
    return ok ? 0 : 1;
}
