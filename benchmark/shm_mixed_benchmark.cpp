#include "cmw_endpoints.h"
#include "transport_resources.h"
#include "transport_stats.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <thread>

namespace cmw_bench {
namespace {

using namespace std::chrono_literals;
using hnu::cmw::transport::MessageInfo;
constexpr uint64_t kControlHz = 100;
constexpr uint64_t kImageHz = 30;
constexpr size_t kControlBytes = 64;
constexpr size_t kImageBytes = 1024 * 1024;
constexpr uint64_t kPeriodNs = 1000000000ULL / kControlHz;

struct Settings {
    uint64_t seconds = 2;
    uint64_t delay_ms = 25;
};

Settings Parse(int argc, char** argv) {
    Settings settings;
    for (int i = 1; i < argc; ++i) {
        const std::string key = argv[i];
        if (++i == argc) throw std::invalid_argument("missing value for " + key);
        if (key == "--seconds") settings.seconds = Number(argv[i], 1, 3600);
        else if (key == "--delay-ms") settings.delay_ms = Number(argv[i], 0, 100);
        else throw std::invalid_argument("unknown option " + key);
    }
    return settings;
}

// The sizes include both fields. Stamp immediately before Transmit/Publish.
void Fill(uint8_t* data, size_t size, uint64_t sequence) {
    FillPayload(data + kLoanHeaderBytes, size - kLoanHeaderBytes, sequence);
    std::memcpy(data, &sequence, sizeof(sequence));
    const auto stamp = MonotonicNs();
    std::memcpy(data + sizeof(sequence), &stamp, sizeof(stamp));
}

struct Stream {
    explicit Stream(uint64_t count) : stats(count, 1) {}
    DeliveryStats stats;
    uint64_t over_10ms = 0;
};

struct Inbox {
    explicit Inbox(uint64_t seconds) : control(seconds * kControlHz), image(seconds * kImageHz) {}

    void Record(Stream& stream, const uint8_t* data, size_t size,
                const MessageInfo& info, uint64_t arrival) {
        uint64_t sequence = 0, stamp = 0;
        if (data) {
            std::memcpy(&sequence, data, sizeof(sequence));
            std::memcpy(&stamp, data + sizeof(sequence), sizeof(stamp));
        }
        // The image callback holds its loan through the delay and the full check.
        const bool valid = data && sequence == info.seq_num() && stamp && stamp <= arrival &&
            CheckPayload(data + kLoanHeaderBytes, size - kLoanHeaderBytes, sequence);
        const auto lag = valid ? arrival - stamp : 0;
        std::lock_guard<std::mutex> lock(mutex);
        const auto before = stream.stats.Received();
        stream.stats.Record(0, valid ? sequence : 0, lag);
        if (lag > kPeriodNs && stream.stats.Received() != before) ++stream.over_10ms;
        if (control.stats.Complete() && image.stats.Complete()) changed.notify_one();
    }

    std::mutex mutex;
    std::condition_variable changed;
    Stream control, image;
};

struct Writer {
    uint64_t sent = 0;
    uint64_t max_release_lag_ns = 0;
    uint64_t elapsed_ns = 0;
};

template <typename Publish>
void Send(Writer& writer, Clock::time_point start, uint64_t seconds, uint64_t hz,
          Publish publish) {
    for (uint64_t i = 0; i < seconds * hz; ++i) {
        const auto due = start + Nanoseconds(i * 1000000000ULL / hz);
        std::this_thread::sleep_until(due);
        const auto lag = std::chrono::duration_cast<Nanoseconds>(Clock::now() - due).count();
        if (lag > 0) writer.max_release_lag_ns =
            std::max(writer.max_release_lag_ns, static_cast<uint64_t>(lag));
        if (!publish(i + 1)) break;
        ++writer.sent;
    }
    writer.elapsed_ns = std::chrono::duration_cast<Nanoseconds>(Clock::now() - start).count();
}

bool Report(const char* name, const Stream& stream, const Writer& writer, uint64_t elapsed) {
    const auto s = stream.stats.Summarize(elapsed);
    std::cout << ' ' << name << "_expected=" << s.expected << ' ' << name << "_sent=" << writer.sent
              << ' ' << name << "_received=" << s.received << ' ' << name << "_lost=" << s.lost
              << ' ' << name << "_duplicates=" << s.duplicates
              << ' ' << name << "_out_of_order=" << s.out_of_order
              << ' ' << name << "_invalid=" << s.invalid
              << ' ' << name << "_p50_ns=" << s.p50_ns << ' ' << name << "_p99_ns=" << s.p99_ns
              << ' ' << name << "_max_ns=" << s.max_ns << ' ' << name << "_over_10ms=" << stream.over_10ms
              << ' ' << name << "_max_release_lag_ns=" << writer.max_release_lag_ns
              << ' ' << name << "_tx_window_ns=" << writer.elapsed_ns;
    return writer.sent == s.expected && !s.lost && !s.duplicates && !s.out_of_order && !s.invalid;
}

bool Run(const Settings& settings) {
    const auto session = MonotonicNs();
    Options opt;
    opt.transport = "mixed_control";
    const auto control = Attributes(opt, session);
    opt.transport = "mixed_image";
    const auto image = Attributes(opt, session);
    auto* transport = Transport::Instance();
    auto inbox = std::make_shared<Inbox>(settings.seconds);
    auto rx = transport->CreateReceiver<std::string>(control,
        [inbox](const std::shared_ptr<std::string>& msg, const MessageInfo& info, const auto&) {
            const auto arrival = MonotonicNs();
            const auto* data = msg && msg->size() == kControlBytes ?
                reinterpret_cast<const uint8_t*>(msg->data()) : nullptr;
            inbox->Record(inbox->control, data, kControlBytes, info, arrival);
        }, OptionalMode::SHM);
    auto image_rx = transport->CreateZeroCopyReceiver(image,
        [inbox, delay = std::chrono::milliseconds(settings.delay_ms)](
            const std::shared_ptr<const ReadableLoan>& frame, const MessageInfo& info, const auto&) {
            const auto arrival = MonotonicNs();
            // Deliberately occupy the dispatcher. No application-side worker or queue.
            std::this_thread::sleep_for(delay);
            const auto* data = frame && frame->size() == kImageBytes ? frame->data() : nullptr;
            inbox->Record(inbox->image, data, kImageBytes, info, arrival);
        });
    auto tx = transport->CreateTransmitter<std::string>(control, OptionalMode::SHM);
    auto image_tx = transport->CreateZeroCopyTransmitter(image);
    if (!rx || !image_rx || !tx || !image_tx) throw std::runtime_error("SHM endpoint setup failed");

    Writer commands, frames;
    auto cmd = std::make_shared<std::string>(kControlBytes, '\0');
    // Start the worker before measuring to keep thread creation out of the phase offset.
    std::promise<Clock::time_point> release;
    auto first_frame = release.get_future();
    std::thread camera([&] {
        Send(frames, first_frame.get(), settings.seconds, kImageHz, [&](uint64_t sequence) {
            auto frame = image_tx->Loan(kImageBytes);
            if (!frame || !frame.data() || frame.size() != kImageBytes) return false;
            Fill(frame.data(), kImageBytes, sequence);
            return image_tx->Publish(std::move(frame));
        });
    });
    std::this_thread::sleep_for(50ms);
    const auto before = Usage::Now();
    const auto start = Clock::now();
    release.set_value(start);
    // Fixed phase so the first command falls inside a slow image callback.
    Send(commands, start + 3ms, settings.seconds, kControlHz, [&](uint64_t sequence) {
        Fill(reinterpret_cast<uint8_t*>(&(*cmd)[0]), kControlBytes, sequence);
        return tx->Transmit(cmd);
    });
    camera.join();
    if (commands.sent == settings.seconds * kControlHz && frames.sent == settings.seconds * kImageHz) {
        std::unique_lock<std::mutex> lock(inbox->mutex);
        const auto drain = 4s + std::chrono::milliseconds(frames.sent * settings.delay_ms);
        inbox->changed.wait_for(lock, drain, [&] {
            return inbox->control.stats.Complete() && inbox->image.stats.Complete();
        });
    }
    const auto elapsed = std::chrono::duration_cast<Nanoseconds>(Clock::now() - start).count();
    const auto usage = Usage::Now().Since(before);
    std::this_thread::sleep_for(5ms);  // Observe queued duplicates outside the CPU window.
    image_rx.reset();
    rx.reset();
    std::lock_guard<std::mutex> lock(inbox->mutex);
    std::cout << std::setprecision(10) << "shm_mixed seconds=" << settings.seconds
              << " delay_ms=" << settings.delay_ms << " control_bytes=" << kControlBytes
              << " control_hz=" << kControlHz << " image_bytes=" << kImageBytes
              << " image_hz=" << kImageHz << " elapsed_ns=" << elapsed;
    const bool control_ok = Report("control", inbox->control, commands, elapsed);
    const bool image_ok = Report("image", inbox->image, frames, elapsed);
    PrintUsage(std::cout, "process", usage, elapsed);
    const bool ok = control_ok && image_ok;
    std::cout << " delivery_status=" << (ok ? "complete" : "failed") << std::endl;
    return ok;
}

}  // namespace
}  // namespace cmw_bench

int main(int argc, char** argv) {
    try {
        const auto settings = cmw_bench::Parse(argc, argv);
        if (!cmw_bench::Initialize("cmw_benchmark_shm_mixed")) return 1;
        const bool ok = cmw_bench::Run(settings);
        cmw_bench::Shutdown();
        return ok ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << "SHM mixed benchmark failed: " << e.what()
                  << "\nUsage: cmw_benchmark_shm_mixed [--seconds 1..3600] [--delay-ms 0..100]\n";
        return 1;
    }
}
