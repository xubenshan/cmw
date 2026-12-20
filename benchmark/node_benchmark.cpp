// Same-host, two-process measurement through the public Node API. The socket
// carries only setup barriers, warm-up acknowledgements and aggregate counters.
#include "cmw_sample.h"
#include "transport_control.h"
#include "transport_resources.h"
#include "transport_stats.h"

#include <signal.h>
#include <sys/wait.h>

#include <algorithm>
#include <condition_variable>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include <cmw/init.h>

namespace cmw_bench {
namespace {
using namespace std::chrono_literals;
using namespace hnu::cmw;
using transport::ReadableLoan;

struct Settings {
    std::string name, topic;
    OptionalMode mode = RTPS;
    std::string overflow = "drop_oldest";
    OverflowPolicy policy = OverflowPolicy::DROP_OLDEST;
    uint32_t block_timeout_ms = DEFAULT_BLOCK_TIMEOUT_MS;
    uint64_t bytes = 1024, count = 1000, rate = 100, warmup = 32;
    uint32_t pending = 32, drain_ms = 1000, writer_depth = 2;
    bool strict = false;

    uint64_t Offset(uint64_t sequence) const {
        return rate ? sequence * 1000000000ULL / rate : 0;
    }
};

Settings Parse(int argc, char** argv) {
    Settings s;
    if (argc > 1) s.name = argv[1];
    if (s.name == "shm") s.mode = SHM;
    else if (s.name == "shm_zero_copy") s.mode = SHM_ZERO_COPY;
    else if (s.name != "rtps") throw std::invalid_argument("expected rtps, shm or shm_zero_copy");
    for (int i = 2; i < argc; ++i) {
        const std::string key = argv[i];
        if (key == "--strict") { s.strict = true; continue; }
        if (++i == argc) throw std::invalid_argument("missing value for " + key);
        if (key == "--size") s.bytes = Number(argv[i], 1, 4 * 1024 * 1024);
        else if (key == "--count") s.count = Number(argv[i], 1, 1000000);
        else if (key == "--rate") s.rate = Number(argv[i], 0, 1000000);
        else if (key == "--warmup") s.warmup = Number(argv[i], 1, 10000);
        else if (key == "--pending") s.pending = Number(argv[i], 1, 65536);
        else if (key == "--overflow") {
            s.overflow = argv[i];
            if (s.overflow == "drop_oldest") s.policy = OverflowPolicy::DROP_OLDEST;
            else if (s.overflow == "drop_newest") s.policy = OverflowPolicy::DROP_NEWEST;
            else if (s.overflow == "keep_latest") s.policy = OverflowPolicy::KEEP_LATEST;
            else if (s.overflow == "block") s.policy = OverflowPolicy::BLOCK;
            else throw std::invalid_argument("unknown queue overflow policy");
        } else if (key == "--block-timeout-ms") s.block_timeout_ms = Number(argv[i], 0, 60000);
        else if (key == "--writer-depth" && s.mode == RTPS)
            s.writer_depth = Number(argv[i], 1, 64);
        else if (key == "--drain-ms") s.drain_ms = Number(argv[i], 1, 60000);
        else throw std::invalid_argument("unknown argument " + key);
    }
    s.topic = "/cmw/node_benchmark/" + std::to_string(getpid()) + "/" +
              std::to_string(MonotonicNs());
    return s;
}

template <typename Predicate>
void WaitForDiscovery(Predicate ready) {
    const auto end = Clock::now() + 10s;
    while (!ready()) {
        if (Clock::now() >= end) throw std::runtime_error("Node discovery timed out");
        std::this_thread::sleep_for(5ms);
    }
}

class Source {
 public:
    explicit Source(const Settings& s) : bytes_(s.bytes) {
        node_ = CreateNode("node_tx_" + std::to_string(getpid()));
        std::shared_ptr<PublisherBase> endpoint;
        if (s.mode == SHM_ZERO_COPY) {
            loaned_ = node_->CreateZeroCopyPublisher(s.topic);
            endpoint = loaned_;
        } else {
            RoleAttributes attr;
            attr.channel_name = s.topic;
            attr.transport_mode = s.mode;
            attr.qos_profile.depth = s.writer_depth;
            normal_ = node_->CreatePublisher<Sample>(attr);
            sample_ = std::make_shared<Sample>();
            sample_->payload.resize(s.bytes);
            endpoint = normal_;
        }
        if (!endpoint || endpoint->GetTransportMode() != s.mode)
            throw std::runtime_error("wrong or missing Node publisher");
        WaitForDiscovery([&] { return endpoint->HasSubscriber(); });
    }

    bool Write(uint64_t sequence, uint64_t stamp) {
        if (loaned_) {
            auto loan = loaned_->Loan(kLoanHeaderBytes + bytes_);
            if (!loan) return false;
            std::memcpy(loan.data(), &sequence, sizeof(sequence));
            std::memcpy(loan.data() + sizeof(sequence), &stamp, sizeof(stamp));
            FillPayload(loan.data() + kLoanHeaderBytes, bytes_, sequence);
            return loaned_->Publish(std::move(loan));
        }
        // Both serialized transmitters consume the sample synchronously.
        sample_->sequence = sequence;
        sample_->timestamp_ns = stamp;
        FillPayload(reinterpret_cast<uint8_t*>(&sample_->payload[0]), bytes_, sequence);
        return normal_->Publish(sample_);
    }

 private:
    size_t bytes_;
    std::unique_ptr<Node> node_;
    std::shared_ptr<Publisher<Sample>> normal_;
    std::shared_ptr<ZeroCopyPublisher> loaned_;
    std::shared_ptr<Sample> sample_;
};

uint64_t Percentile(const std::vector<uint64_t>& sorted, size_t p) {
    return sorted.empty() ? 0 : sorted[(sorted.size() * p + 99) / 100 - 1];
}

bool Send(const Settings& s, Control& peer) {
    Source source(s);
    const auto limit = Clock::now() + 10s;
    do {
        if (Clock::now() >= limit || !source.Write(0, 0))
            throw std::runtime_error("data discovery probe failed");
    } while (!peer.Wait(100));
    if (peer.Read() != "ready") throw std::runtime_error("missing data probe");
    for (uint64_t i = 1; i <= s.warmup; ++i) {
        if (!source.Write(0, i) || peer.Read() != std::to_string(i))
            throw std::runtime_error("warm-up failed");
    }
    std::vector<uint64_t> durations;
    durations.reserve(s.count);
    if (peer.Read() != "start") throw std::runtime_error("missing start barrier");
    SendReport report;
    report.pid = getpid();
    const auto before = Usage::Now();
    report.start_ns = MonotonicNs();
    auto progress = report.start_ns;
    for (uint64_t seq = 1; seq <= s.count; ++seq) {
        // Do not skip scheduled sends. Track deadline misses against this
        // original schedule separately from the latency of actual attempts.
        if (s.rate) std::this_thread::sleep_until(
            Clock::time_point(Nanoseconds(report.start_ns + s.Offset(seq))));
        const auto start = MonotonicNs();
        const bool ok = source.Write(seq, start);
        const auto end = MonotonicNs();
        if (ok) durations.push_back(end - start);
        if (end - progress > 5000000000ULL) {
            peer.Send("progress");
            progress = end;
        }
    }
    report.elapsed_ns = MonotonicNs() - report.start_ns;
    report.usage = Usage::Now().Since(before);
    peer.Send(report.Encode());
    peer.Send(std::to_string(durations.size()));
    // Sorting is outside both measurement windows and cannot compete with
    // delivery of the remaining frames on the same machine.
    if (peer.Read(s.drain_ms + 10000) != "drained") return false;
    std::sort(durations.begin(), durations.end());
    peer.Send(std::to_string(Percentile(durations, 50)));
    peer.Send(std::to_string(Percentile(durations, 99)));
    return peer.Read() == "finished";
}

struct Inbox {
    explicit Inbox(const Settings& settings)
        : s(settings), entry(s.count, 1), done(s.count, 1), completion(s.count) {}

    void Record(uint64_t arrival, uint64_t seq, uint64_t stamp, const uint8_t* payload,
                size_t length) {
        const bool valid = payload && length == s.bytes && CheckPayload(payload, length, seq);
        const auto end = MonotonicNs();
        std::lock_guard<std::mutex> lock(mutex);
        if (!seq && valid && stamp <= s.warmup) {
            probed = true;
            warmed = std::max(warmed, stamp);
            changed.notify_one();
            return;
        }
        if (!valid || !seq || !stamp || arrival < stamp || seq > s.count) {
            done.Record(0, 0, 0);
            return;
        }
        entry.Record(0, seq, arrival - stamp);
        done.Record(0, seq, end - stamp);
        if (!completion[seq - 1]) {
            completion[seq - 1] = end;
            last_ns = end;
        }
        if (seq == s.count || done.Complete()) {
            tail_usage = Usage::Now();
            changed.notify_one();
        }
    }

    void WaitForProbe(uint64_t id) {
        std::unique_lock<std::mutex> lock(mutex);
        if (!changed.wait_for(lock, 12s, [&] { return probed && warmed == id; }))
            throw std::runtime_error("missing or corrupt warm-up sample");
    }

    const Settings s;
    std::mutex mutex;
    std::condition_variable changed;
    DeliveryStats entry, done;
    std::vector<uint64_t> completion;
    uint64_t last_ns = 0, warmed = 0;
    bool probed = false;
    Usage tail_usage;
};

std::shared_ptr<SubscriberBase> Subscribe(Node& node, const std::shared_ptr<Inbox>& inbox) {
    SubscriberConfig config;
    config.channel_name = inbox->s.topic;
    config.transport_mode = inbox->s.mode;
    config.qos_profile.depth = 2;
    config.pending_queue_size = inbox->s.pending;
    config.overflow_policy = inbox->s.policy;
    config.block_timeout_ms = inbox->s.block_timeout_ms;
    if (config.transport_mode == SHM_ZERO_COPY) {
        return node.CreateZeroCopySubscriber(config,
            [inbox](const std::shared_ptr<const ReadableLoan>& loan) {
                const auto arrival = MonotonicNs();
                if (!loan || loan->size() < kLoanHeaderBytes) {
                    inbox->Record(arrival, 0, 0, nullptr, 0);
                    return;
                }
                uint64_t seq, stamp;
                std::memcpy(&seq, loan->data(), sizeof(seq));
                std::memcpy(&stamp, loan->data() + sizeof(seq), sizeof(stamp));
                inbox->Record(arrival, seq, stamp, loan->data() + kLoanHeaderBytes,
                              loan->size() - kLoanHeaderBytes);
            });
    }
    return node.CreateSubscriber<Sample>(config, [inbox](const std::shared_ptr<Sample>& sample) {
        const auto arrival = MonotonicNs();
        inbox->Record(arrival, sample->sequence, sample->timestamp_ns,
                      reinterpret_cast<const uint8_t*>(sample->payload.data()),
                      sample->payload.size());
    });
}

bool Receive(const Settings& s, Control& peer) {
    auto node = CreateNode("node_rx_" + std::to_string(getpid()));
    auto inbox = std::make_shared<Inbox>(s);
    auto sub = Subscribe(*node, inbox);
    if (!sub || sub->GetTransportMode() != s.mode || sub->PendingQueueSize() != s.pending ||
        sub->GetOverflowPolicy() != s.policy || sub->GetBlockTimeoutMs() != s.block_timeout_ms)
        throw std::runtime_error("wrong or missing Node subscriber");
    WaitForDiscovery([&] { return sub->HasPublisher(); });
    inbox->WaitForProbe(0);
    peer.Send("ready");
    for (uint64_t i = 1; i <= s.warmup; ++i) {
        inbox->WaitForProbe(i);
        peer.Send(std::to_string(i));
    }
    // The sender cannot start measured traffic until we release the barrier.
    const auto warm = sub->GetPendingQueueStats();
    const auto before = Usage::Now();
    const auto begin = MonotonicNs();
    peer.Send("start");
    std::string line;
    do { line = peer.Read(); } while (line == "progress");
    const auto tx = SendReport::Decode(line);
    const auto sent = Number(peer.Read(), 0, s.count);
    Usage rx;
    uint64_t rx_ns;
    bool tail_seen, drain_timeout = false;
    {
        std::unique_lock<std::mutex> lock(inbox->mutex);
        // A rejected final frame never signals the callback. Poll only after
        // publishing finishes and stop as soon as all deliveries are accounted
        // for, so a deliberate queue drop does not add a full second of CPU.
        const auto deadline = Clock::now() + std::chrono::milliseconds(s.drain_ms);
        while (inbox->done.Received() + (sub->GetPendingQueueStats().Dropped() - warm.Dropped()) < sent) {
            if (Clock::now() >= deadline) {
                drain_timeout = true;
                break;
            }
            inbox->changed.wait_until(lock, std::min(deadline, Clock::now() + 1ms));
        }
        // Use the callback-side sample whenever possible. Otherwise report
        // the receiver observation window explicitly, including the drain.
        tail_seen = inbox->last_ns && inbox->completion.back() == inbox->last_ns;
        rx = (tail_seen ? inbox->tail_usage : Usage::Now()).Since(before);
        rx_ns = (tail_seen ? inbox->last_ns : MonotonicNs()) - begin;
    }
    std::this_thread::sleep_for(5ms);  // observe trailing duplicates
    sub->Shutdown();
    const auto queue = sub->GetPendingQueueStats();
    peer.Send("drained");
    const auto write50 = Number(peer.Read(), 0, 9999999999999999999ULL);
    const auto write99 = Number(peer.Read(), 0, 9999999999999999999ULL);
    const auto elapsed = std::max(tx.elapsed_ns,
        inbox->last_ns > tx.start_ns ? inbox->last_ns - tx.start_ns : uint64_t{0});
    const auto arrival = inbox->entry.Summarize(elapsed);
    const auto stats = inbox->done.Summarize(elapsed);
    uint64_t missed = 0;
    if (s.rate) {
        for (uint64_t i = 0; i < s.count; ++i)
            if (inbox->completion[i] > tx.start_ns + s.Offset(i + 2)) ++missed;
    }
    const auto lost = sent >= stats.received ? sent - stats.received : 0;
    const auto dropped = queue.Dropped() - warm.Dropped();
    const auto queue_received = queue.received - warm.received;
    const auto queue_dequeued = queue.dequeued - warm.dequeued;
    const bool valid = stats.received && stats.received <= sent && !stats.invalid &&
                       !stats.out_of_order && !stats.duplicates && dropped <= lost &&
                       !queue.pending && !queue.waiting && queue_dequeued == stats.received &&
                       queue_received == queue_dequeued + dropped;
    const bool complete = valid && stats.received == s.count;
    std::ostringstream out;
    out << std::setprecision(12) << "transport_" << s.name
        << " layer=node mode=process sender_pid=" << tx.pid << " receiver_pid=" << getpid()
        << " payload_bytes=" << s.bytes << " rate_hz=" << s.rate << " pending=" << s.pending
        << " overflow=" << s.overflow << " block_timeout_ms=" << s.block_timeout_ms
        << " writer_depth=" << (s.mode == RTPS ? s.writer_depth : 0)
        << " warmup=" << s.warmup << " drain_ms=" << s.drain_ms
        << " validation=full delivery_status=" << (!valid ? "invalid" : complete ? "complete" : "partial")
        << " attempted=" << s.count << " sent=" << sent << " send_failed=" << s.count - sent
        << " received=" << stats.received << " lost=" << lost
        << " queue_received=" << queue_received
        << " queue_enqueued=" << queue.enqueued - warm.enqueued
        << " queue_dequeued=" << queue_dequeued
        << " queue_dropped=" << dropped
        << " queue_dropped_oldest=" << queue.dropped_oldest - warm.dropped_oldest
        << " queue_dropped_newest=" << queue.dropped_newest - warm.dropped_newest
        << " queue_dropped_timeout=" << queue.dropped_timeout - warm.dropped_timeout
        << " queue_dropped_overload=" << queue.dropped_overload - warm.dropped_overload
        << " queue_dropped_shutdown=" << queue.dropped_shutdown - warm.dropped_shutdown
        << " queue_blocked=" << queue.blocked - warm.blocked
        << " queue_high_watermark=" << queue.high_watermark
        << " warmup_high_watermark=" << warm.high_watermark
        << " queue_pending=" << queue.pending << " queue_waiting=" << queue.waiting
        << " unaccounted_lost=" << (lost >= dropped ? lost - dropped : 0)
        << " rx_tail_seen=" << tail_seen << " drain_timeout=" << drain_timeout
        << " invalid=" << stats.invalid << " duplicates=" << stats.duplicates
        << " out_of_order=" << stats.out_of_order << " deadline_missed=" << missed
        << " elapsed_ns=" << elapsed << " throughput_msg_per_s=" << stats.throughput_msg_per_s
        << " mib_per_s=" << stats.throughput_msg_per_s * s.bytes / 1048576.
        << " entry_p50_ns=" << arrival.p50_ns << " entry_p99_ns=" << arrival.p99_ns
        << " p50_ns=" << stats.p50_ns << " p95_ns=" << stats.p95_ns
        << " p99_ns=" << stats.p99_ns << " max_ns=" << stats.max_ns
        << " tx_p50_ns=" << write50 << " tx_p99_ns=" << write99
        << " tx_window_ns=" << tx.elapsed_ns << " rx_window_ns=" << rx_ns
        << " cpu_us_per_delivery=" << (stats.received ?
            (rx.cpu_us + tx.usage.cpu_us) / double(stats.received) : 0);
    PrintUsage(out, "tx", tx.usage, tx.elapsed_ns);
    PrintUsage(out, "rx", rx, rx_ns);
    std::cout << out.str() << std::endl;
    peer.Send("finished");
    return valid && (!s.strict || complete);
}

bool RunPeer(int fd, const Settings& s, bool sender) {
    Control peer(fd);
    if (!Init(sender ? "node_bench_tx" : "node_bench_rx")) return false;
    logger::Logger::Instance()->level(logger::Logger::LOG_ERROR);
    bool ok = false;
    try {
        ok = sender ? Send(s, peer) : Receive(s, peer);
    } catch (const std::exception& e) {
        std::cerr << (sender ? "sender: " : "receiver: ") << e.what() << '\n';
    }
    peer.Close();
    Clear();
    return ok;
}

bool Run(const Settings& s) {
    int fd[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, fd) != 0)
        throw std::system_error(errno, std::generic_category(), "socketpair");
    const pid_t child = fork();  // before all CMW initialization and threads
    if (child < 0) throw std::system_error(errno, std::generic_category(), "fork");
    if (!child) {
        close(fd[0]);
        _exit(RunPeer(fd[1], s, true) ? 0 : 1);
    }
    close(fd[1]);
    const bool ok = RunPeer(fd[0], s, false);
    const auto end = Clock::now() + 5s;
    while (Clock::now() < end) {
        int status = 0;
        const auto result = waitpid(child, &status, WNOHANG);
        if (result == child) return ok && WIFEXITED(status) && WEXITSTATUS(status) == 0;
        if (result < 0 && errno != EINTR) return false;
        std::this_thread::sleep_for(5ms);
    }
    kill(child, SIGKILL);
    while (waitpid(child, nullptr, 0) < 0 && errno == EINTR) {}
    return false;
}
}  // namespace
}  // namespace cmw_bench

int main(int argc, char** argv) {
    const char* usage = "cmw_benchmark_node rtps|shm|shm_zero_copy [--size BYTES] [--count N] "
        "[--rate HZ (0 = unpaced)] [--pending N] [--warmup N] [--drain-ms MS] [--writer-depth N (RTPS)] "
        "[--overflow drop_oldest|drop_newest|keep_latest|block] [--block-timeout-ms MS (0 = indefinite)] [--strict]";
    if (argc == 2 && std::string(argv[1]) == "--help") {
        std::cout << usage << '\n';
        return 0;
    }
    try {
        return cmw_bench::Run(cmw_bench::Parse(argc, argv)) ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n' << usage << '\n';
        return 2;
    }
}
