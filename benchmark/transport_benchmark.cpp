#include "transport_control.h"
#include "transport_resources.h"
#include "transport_stats.h"

#include <signal.h>
#include <sys/wait.h>

#include <algorithm>
#include <condition_variable>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#ifdef CMW_BENCHMARK_ROS2
#include "ros2_endpoints.h"
#else
#include "cmw_endpoints.h"
#endif

namespace cmw_bench {
namespace {

using namespace std::chrono_literals;

uint64_t SampleClock(const Options& opt) {
    if (!opt.synced_clocks) return MonotonicNs();
    return std::chrono::duration_cast<Nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

bool Publish(const Options& opt, Control& peer) {
    if (peer.Read() != opt.Signature()) {
        peer.Send("rejected");
        throw std::runtime_error("workload mismatch");
    }
    peer.Send("accepted");
    const auto session = Number(peer.Read(), 1, 9999999999999999999ULL);
    Publisher tx(opt, session);
    const auto deadline = Clock::now() + 10s;
    do {
        if (Clock::now() >= deadline || !tx.Write(0, 0)) {
            throw std::runtime_error("discovery probe failed or timed out");
        }
    } while (!peer.Wait(100));
    if (peer.Read() != "start") throw std::runtime_error("missing start signal");

    SendReport report;
    report.pid = getpid();
    const Usage before = Usage::Now();
    const auto start = Clock::now();
    report.start_ns = std::chrono::duration_cast<Nanoseconds>(start.time_since_epoch()).count();
    auto next_progress = start + 5s;
    for (uint64_t i = 0; i < opt.count; ++i) {
        // Schedule N samples over N periods, including the first period.
        if (opt.rate) {
            std::this_thread::sleep_until(start + Nanoseconds((i + 1) * 1000000000ULL / opt.rate));
        }
        if (!tx.Write(i + 1, SampleClock(opt))) {
            throw std::runtime_error("send failed at sequence " + std::to_string(i + 1));
        }
        // A long run stays observable without a per-message control round trip.
        if (Clock::now() >= next_progress) {
            peer.Send("progress");
            next_progress = Clock::now() + 5s;
        }
    }
    report.elapsed_ns = MonotonicNs() - report.start_ns;
    report.usage = Usage::Now().Since(before);
    peer.Send(report.Encode());
    // Keep the writer alive until the receiver drains outstanding deliveries.
    return peer.Read(static_cast<int>(opt.drain_ms) + 15000) == "finished";
}

struct Inbox {
    explicit Inbox(const Options& opt) : stats(opt.count, opt.consumers), ready(opt.consumers) {}

    void Receive(const Options& opt, size_t consumer, uint64_t sequence,
                 uint64_t timestamp, bool valid) {
        if (sequence == 0 && timestamp == 0 && valid) {
            std::lock_guard<std::mutex> lock(mutex);
            if (!ready[consumer]) {
                ready[consumer] = true;
                ++matched;
                changed.notify_one();
            }
            return;
        }
        // Delay one real callback. Shared dispatch can also affect other listeners.
        if (consumer == 0 && opt.slow_us) {
            std::this_thread::sleep_for(std::chrono::microseconds(opt.slow_us));
        }
        const auto now = MonotonicNs();
        const bool comparable = !opt.Remote() || opt.synced_clocks;
        const auto stamp = opt.synced_clocks ? SampleClock(opt) : now;
        std::lock_guard<std::mutex> lock(mutex);
        if (closed) return;
        if (comparable && stamp < timestamp) bad_clock = true;
        const auto before = stats.Received();
        stats.Record(consumer, valid ? sequence : 0,
                     comparable && stamp >= timestamp ? stamp - timestamp : 0);
        if (before != stats.Received()) last_unique_ns = std::max(last_unique_ns, now);
        last_arrival = Clock::time_point(Nanoseconds(now));
        if (stats.Complete()) changed.notify_one();
    }

    std::mutex mutex;
    std::condition_variable changed;
    DeliveryStats stats;
    std::vector<bool> ready;
    size_t matched = 0;
    uint64_t last_unique_ns = 0;
    Clock::time_point last_arrival{};
    bool bad_clock = false;
    bool closed = false;
};

void PrintReport(const Options& opt, const SendReport& tx, const Usage& rx, uint64_t rx_ns,
                 uint64_t elapsed_ns, const Summary& s, bool latency_available) {
    const auto latency = [latency_available](uint64_t ns) {
        return latency_available ? std::to_string(ns) : std::string("NA");
    };
    std::ostringstream out;
    out << std::setprecision(10) << "transport_" << opt.transport
        << " mode=" << opt.mode << " sender_pid=" << tx.pid << " receiver_pid=" << getpid()
        << " payload_bytes=" << opt.bytes << " consumers=" << opt.consumers
        << " rate_hz=" << opt.rate << " slow_us=" << opt.slow_us
        << " rtps_depth=" << (opt.SharedMemory() ? 0 : opt.depth)
        << " drain_ms=" << opt.drain_ms
        << " delivery_status=" << (s.invalid ? "invalid" : s.lost ? "partial" :
                                   s.duplicates || s.out_of_order ? "anomalies" : "complete")
        << " sent=" << opt.count << " expected=" << s.expected << " received=" << s.received
        << " messages=" << s.received
        << " lost=" << s.lost << " duplicates=" << s.duplicates
        << " out_of_order=" << s.out_of_order << " invalid=" << s.invalid
        << " loss_pct=" << s.loss_pct << " duplicate_pct=" << s.duplicate_pct
        << " out_of_order_pct=" << s.out_of_order_pct
        << " elapsed_ns=" << elapsed_ns << " throughput_msg_per_s=" << s.throughput_msg_per_s
        << " latency_clock=" << (!latency_available ? "unavailable" :
                                  opt.synced_clocks ? "realtime" : "monotonic")
        << " p50_ns=" << latency(s.p50_ns) << " p95_ns=" << latency(s.p95_ns)
        << " p99_ns=" << latency(s.p99_ns) << " p999_ns=" << latency(s.p999_ns)
        << " max_ns=" << latency(s.max_ns)
        << " resource_scope=" << (opt.mode == "local" ? "combined" : "separate")
        << " cpu_us_per_delivery=" << (s.received ?
            (rx.cpu_us + (opt.mode == "local" ? 0 : tx.usage.cpu_us)) / double(s.received) : 0)
        << " tx_window_ns=" << tx.elapsed_ns << " rx_window_ns=" << rx_ns;
    // In local mode getrusage measures the whole process. Count it once under rx.
    PrintUsage(out, "tx", opt.mode == "local" ? Usage{} : tx.usage, tx.elapsed_ns);
    PrintUsage(out, "rx", rx, rx_ns);
    if (opt.fill) out << " payload_mode=sequence validation=full";
    std::cout << out.str() << std::endl;
}

bool Subscribe(const Options& opt, Control& peer, Receivers& receivers) {
    peer.Send(opt.Signature());
    if (peer.Read() != "accepted") throw std::runtime_error("workload mismatch");
    auto inbox = std::make_shared<Inbox>(opt);
    const auto session = MonotonicNs();
    receivers.Subscribe(opt, session, [inbox, &opt](size_t consumer, uint64_t sequence,
                                                   uint64_t stamp, bool valid) {
        inbox->Receive(opt, consumer, sequence, stamp, valid);
    });
    peer.Send(std::to_string(session));
    {
        std::unique_lock<std::mutex> lock(inbox->mutex);
        if (!inbox->changed.wait_for(lock, 12s, [&] { return inbox->matched == opt.consumers; })) {
            throw std::runtime_error("not all consumers received a discovery probe");
        }
    }

    const Usage before = Usage::Now();
    const auto begin = MonotonicNs();
    peer.Send("start");
    std::string line;
    do {
        line = peer.Read();
    } while (line == "progress");
    const auto report = SendReport::Decode(line);
    {
        std::unique_lock<std::mutex> lock(inbox->mutex);
        inbox->changed.wait_for(lock, std::chrono::milliseconds(opt.drain_ms),
                                [&] { return inbox->stats.Complete(); });
    }
    const auto rx_ns = MonotonicNs() - begin;
    const Usage rx = Usage::Now().Since(before);
    {
        // Count queued duplicates after the final unique delivery. Bound the
        // quiet period and exclude it from the CPU and throughput windows.
        std::unique_lock<std::mutex> lock(inbox->mutex);
        const auto limit = Clock::now() + std::min(20ms, std::chrono::milliseconds(opt.drain_ms));
        while (inbox->stats.Complete()) {
            const auto until = std::min(limit, inbox->last_arrival + 5ms);
            if (Clock::now() >= until) break;
            inbox->changed.wait_until(lock, until);
        }
        inbox->closed = true;
    }
    // Never subtract monotonic timestamps from different machines. Remote runs
    // conservatively include the starting control signal in the receive window.
    const auto start = opt.Remote() ? begin : report.start_ns;
    const auto receive_ns = inbox->last_unique_ns > start ? inbox->last_unique_ns - start : 0;
    const auto elapsed_ns = std::max(report.elapsed_ns, receive_ns);
    const auto stats = inbox->stats.Summarize(elapsed_ns);
    const bool latency_available = (!opt.Remote() || opt.synced_clocks) &&
                                   !inbox->bad_clock && stats.received;
    PrintReport(opt, report, rx, rx_ns, elapsed_ns, stats, latency_available);
    const bool ok = stats.received && !stats.invalid &&
                    (!opt.strict || (!stats.lost && !stats.duplicates && !stats.out_of_order));
    peer.Send(ok ? "finished" : "failed");
    return ok;
}

template <typename Function>
bool TryRun(Control& control, Function run) {
    bool result = false;
    try {
        result = run();
    } catch (const std::exception& e) {
        std::cerr << "benchmark failed: " << e.what() << std::endl;
    }
    control.Close();
    return result;
}

bool ReapSender(pid_t pid) {
    const auto deadline = Clock::now() + 5s;
    int status = 0;
    while (Clock::now() < deadline) {
        const auto reaped = waitpid(pid, &status, WNOHANG);
        if (reaped == pid) return WIFEXITED(status) && WEXITSTATUS(status) == 0;
        if (reaped < 0 && errno != EINTR) return false;
        std::this_thread::sleep_for(5ms);
    }
    std::cerr << "sender failed to exit within 5 seconds\n";
    kill(pid, SIGKILL);
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
    return false;
}

bool Run(const Options& opt) {
    Receivers receivers;
    auto receive = [&](Control& peer) {
        return TryRun(peer, [&] { return Subscribe(opt, peer, receivers); });
    };
    auto send = [&](Control& peer) {
        return TryRun(peer, [&] { return Publish(opt, peer); });
    };
    bool ok;
    if (opt.Remote()) {
        Control peer(Control::Remote(opt));
        if (!Initialize("cmw_benchmark_remote")) return false;
        ok = opt.listen.empty() ? send(peer) : receive(peer);
    } else {
        int fds[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) {
            throw std::system_error(errno, std::generic_category(), "socketpair");
        }
        Control parent(fds[0]);
        Control child(fds[1]);
        if (opt.mode == "local") {
            if (!Initialize("cmw_benchmark_local")) return false;
            bool sent = false;
            std::thread publisher([&] { sent = send(child); });
            ok = receive(parent);
            publisher.join();
            ok = ok && sent;
        } else {
            // Both participants and all CMW threads must be created after fork.
            const auto pid = fork();
            if (pid < 0) throw std::system_error(errno, std::generic_category(), "fork");
            if (!pid) {
                parent.Close();
                const bool sent = Initialize("cmw_benchmark_sender") && send(child);
                Shutdown();
                _exit(sent ? 0 : 1);
            }
            child.Close();
            ok = Initialize("cmw_benchmark_receiver") && receive(parent);
            parent.Close();
            ok = ReapSender(pid) && ok;
        }
    }
    // No callback mutex is held during teardown. Keep listener objects alive
    // until CMW joins its dispatcher threads.
    Shutdown();
    return ok;
}

}  // namespace
}  // namespace cmw_bench

int main(int argc, char** argv) {
    const char* usage =
#ifdef CMW_BENCHMARK_ROS2
        "cmw_benchmark_ros2 ros2 "
#else
        "cmw_benchmark_transport shm|shm_zero_copy|rtps "
        "[--fill (SHM sequence pattern and full validation, automatic for shm_zero_copy)] "
#endif
        "[--mode process|local] [--size BYTES] "
        "[--count N] [--consumers 1..8] [--rate HZ] [--slow-us US] [--drain-ms MS] "
        "[--strict] [--depth 1..64 (DDS)] [--listen IPv4:port | --connect IPv4:port] "
        "[--synced-clocks]";
    if (argc == 2 && std::string(argv[1]) == "--help") {
        std::cout << usage << '\n';
        return 0;
    }
    try {
        return cmw_bench::Run(cmw_bench::ParseOptions(argc, argv)) ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n' << usage << '\n';
        return 2;
    }
}
