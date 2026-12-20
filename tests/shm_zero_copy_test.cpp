#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/transport/shm/shm_conf.h>
#include <cmw/transport/transport.h>

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using hnu::cmw::common::GlobalData;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::ShmConf;
using hnu::cmw::transport::Transport;
using hnu::cmw::transport::ZeroCopyTransmitter;
using Loan = std::shared_ptr<const hnu::cmw::transport::ReadableLoan>;

#define CHECK(condition)                                                        \
    do {                                                                        \
        if (!(condition)) {                                                     \
            std::cerr << __FILE__ << ':' << __LINE__ << " failed " #condition   \
                      << '\n';                                                  \
            return false;                                                       \
        }                                                                       \
    } while (false)

constexpr size_t kSmall = 64;
constexpr uint64_t kCapacity = 512;
constexpr uint64_t kGrow = kCapacity + 3;
constexpr uint64_t kBase = uint64_t{1} << 40;

size_t Size(uint64_t n) { return n == kGrow ? 64 * 1024 + 3 : kSmall; }

bool Matches(const Loan& msg, uint64_t n) {
    return msg && msg->size() == Size(n) && msg->data() &&
           std::memcmp(msg->data(), &n, sizeof(n)) == 0 &&
           std::all_of(msg->data() + sizeof(n), msg->data() + msg->size(),
                       [n](uint8_t byte) { return byte == n % 251; });
}

bool Send(ZeroCopyTransmitter& tx, uint64_t n) {
    auto loan = tx.Loan(Size(n));
    CHECK(loan && loan.data() && loan.size() == Size(n));
    std::fill_n(loan.data(), loan.size(), static_cast<uint8_t>(n % 251));
    std::memcpy(loan.data(), &n, sizeof(n));
    if (n == 1) {
        CHECK(tx.Publish(std::move(loan)));
        CHECK(!loan && !tx.Publish(std::move(loan)));
    } else {
        MessageInfo info;
        info.set_seq_num(kBase + n);
        CHECK(tx.Publish(std::move(loan), info));
    }
    return true;
}

struct Inbox {
    std::mutex mutex;
    std::condition_variable changed;
    uint64_t received = 0;
    bool valid = true;
    std::array<Loan, 4> saved;

    void OnMessage(const Loan& msg, const MessageInfo& info, const RoleAttributes& attr) {
        std::lock_guard<std::mutex> lock(mutex);
        const auto n = ++received;
        valid = valid && Matches(msg, n) && info.channel_id() == attr.channel_id &&
                (n == 1 || info.seq_num() == kBase + n);
        if (n <= 3) saved[n - 1] = msg;
        if (n == kGrow) saved[3] = msg;
        changed.notify_one();
    }

    bool Wait(uint64_t n) {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, 2s, [&] { return !valid || received >= n; }) &&
               valid && received == n;
    }
};

bool ReleaseAndResume(ZeroCopyTransmitter& tx, Loan& held, uint64_t old, uint64_t next) {
    auto pending = std::async(std::launch::async, [&tx, next] { return Send(tx, next); });
    CHECK(pending.wait_for(50ms) == std::future_status::timeout);
    CHECK(Matches(held, old));
    held.reset();
    CHECK(pending.wait_for(2s) == std::future_status::ready && pending.get());
    return true;
}

// A fixed-layout depth image can be constructed in the reserved block.
// The serialized path must continue to work independently on the same topic.
struct alignas(64) DepthImage {
    uint32_t width;
    uint32_t height;
    uint16_t depth[32 * 24];
};

static_assert(hnu::cmw::transport::IsShmLayout<DepthImage>(), "expected fixed layout");
static_assert(!hnu::cmw::transport::IsShmLayout<std::string>(), "reject dynamic strings");

bool CheckTypedAndIsolation() {
    auto* transport = Transport::Instance();
    RoleAttributes attr{};
    attr.channel_name = "/cmw/test/shm/coexist/" + std::to_string(getpid());
    attr.channel_id = GlobalData::RegisterChannel(attr.channel_name);
    const auto mode = hnu::cmw::config::OptionalMode::SHM;
    std::promise<bool> copied, loaned;
    auto copy_done = copied.get_future();
    auto loan_done = loaned.get_future();
    auto legacy_rx = transport->CreateReceiver<std::string>(attr,
        [&](const std::shared_ptr<std::string>& msg, const MessageInfo& info, const auto&) {
            copied.set_value(*msg == "original" && info.seq_num() == 1);
        }, mode);
    auto legacy_tx = transport->CreateTransmitter<std::string>(attr, mode);
    auto tx = transport->CreateZeroCopyTransmitter(attr);
    CHECK(legacy_tx && legacy_rx && tx);
    auto original = tx->Loan(sizeof(DepthImage));
    CHECK(original && !original.Construct<uint32_t>());
    auto loan = std::move(original);
    CHECK(!original && !original.data() && original.size() == 0);
    auto* image = loan.Construct<DepthImage>();
    CHECK(image && reinterpret_cast<uintptr_t>(image) % alignof(DepthImage) == 0);
    image->width = 32;
    image->height = 24;
    for (size_t i = 0; i < 32 * 24; ++i) image->depth[i] = i;

    // Register during a write reservation. Membership changes must not wait
    // on application code that is still filling a frame.
    auto rx = transport->CreateZeroCopyReceiver(attr,
        [&](const Loan& frame, const MessageInfo& info, const auto&) {
            const auto* depth = frame->As<DepthImage>();
            bool ok = depth && !frame->As<uint32_t>() && depth->width == 32 &&
                      depth->height == 24 && info.seq_num() == 1;
            for (size_t i = 0; ok && i < 32 * 24; ++i) ok = depth->depth[i] == i;
            loaned.set_value(ok);
        });
    CHECK(rx && legacy_tx->Transmit(std::make_shared<std::string>("original")));
    CHECK(copy_done.wait_for(2s) == std::future_status::ready && copy_done.get());
    CHECK(loan_done.wait_for(10ms) == std::future_status::timeout);
    CHECK(tx->Publish(std::move(loan)));
    CHECK(loan_done.wait_for(2s) == std::future_status::ready && loan_done.get());
    return true;
}

bool CheckLoans() {
    RoleAttributes attr{};
    attr.id = 42;  // Reusing one role must not alias independent subscriptions.
    attr.host_ip = GlobalData::Instance()->HostIp();
    attr.host_name = GlobalData::Instance()->HostName();
    attr.process_id = getpid();
    attr.channel_name = "/cmw/test/shm/loan/" + std::to_string(getpid()) + "/" +
                        std::to_string(Clock::now().time_since_epoch().count());
    attr.channel_id = GlobalData::RegisterChannel(attr.channel_name);
    auto* transport = Transport::Instance();
    auto subscribe = [&](const std::shared_ptr<Inbox>& inbox) {
        return transport->CreateZeroCopyReceiver(attr,
            [inbox](const Loan& msg, const MessageInfo& info, const RoleAttributes& self) {
                inbox->OnMessage(msg, info, self);
            });
    };
    auto primary = std::make_shared<Inbox>();
    auto mirror = std::make_shared<Inbox>();
    auto rx = subscribe(primary);
    auto rx2 = subscribe(mirror);
    auto tx = transport->CreateZeroCopyTransmitter(attr);
    auto other = transport->CreateZeroCopyTransmitter(attr);
    CHECK(rx && rx2 && tx && other);

    CHECK(!tx->Loan(0) && !tx->Loan(ShmConf::MaxMessageSize() + 1));
    {
        auto canceled = tx->Loan(kSmall);
        CHECK(canceled);
        const auto start = Clock::now();
        CHECK(!tx->Loan(kSmall) && Clock::now() - start < 500ms);
    }  // Dropping an unpublished loan cancels it without advancing the queue.
    {
        auto foreign = tx->Loan(kSmall);
        CHECK(foreign && !other->Publish(std::move(foreign)));
        CHECK(foreign);  // A rejected publisher cannot steal the reservation.
        auto next = std::async(std::launch::async, [&] { return other->Loan(kSmall); });
        CHECK(next.wait_for(50ms) == std::future_status::timeout);
        foreign.Cancel();
        CHECK(!foreign && next.wait_for(2s) == std::future_status::ready);
        auto replacement = next.get();
        CHECK(replacement);
    }
    CHECK(Send(*tx, 1) && primary->Wait(1) && mirror->Wait(1));
    CHECK(primary->saved[0]->data() == mirror->saved[0]->data());
    rx2.reset();
    primary->saved[0].reset();

    // The second listener still holds frame 1 after disconnecting. Release 2
    // out of order and keep 3 while consuming the rest of the entire ring.
    CHECK(Send(*tx, 2) && Send(*tx, 3) && primary->Wait(3));
    primary->saved[1].reset();
    for (uint64_t n = 4; n <= kCapacity; ++n) CHECK(Send(*tx, n));
    CHECK(primary->Wait(kCapacity));
    const auto start = Clock::now();
    CHECK(!tx->Loan(kSmall));
    const auto elapsed = Clock::now() - start;
    CHECK(elapsed >= 750ms && elapsed < 2500ms);
    CHECK(ReleaseAndResume(*tx, mirror->saved[0], 1, kCapacity + 1));
    CHECK(Send(*tx, kCapacity + 2) && primary->Wait(kCapacity + 2));

    // A larger mapping cannot replace the one still referenced by frame 3.
    CHECK(ReleaseAndResume(*tx, primary->saved[2], 3, kGrow));
    CHECK(primary->Wait(kGrow));
    rx.reset();
    tx.reset();
    other.reset();
    CHECK(Matches(primary->saved[3], kGrow));
    return true;
}

}  // namespace

int main() {
    if (!hnu::cmw::Init("cmw_shm_zero_copy_test")) return 1;
    const bool ok = CheckTypedAndIsolation() && CheckLoans();
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
