// A single interprocess SHM loan feeds two local Node subscriptions. Only
// the slow subscription's allowance for deferred delivery changes between runs.
#include "cmw_sample.h"
#include "node_process.h"
#include "transport_stats.h"

#include <atomic>
#include <condition_variable>
#include <cstring>
#include <mutex>

#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/transport/shm/shm_conf.h>

namespace cmw_bench {
namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;
using Loan = std::shared_ptr<const transport::ReadableLoan>;

struct Settings {
    std::string topic;
    uint64_t size = 4194304, count = 120, warmup = 32, rate = 30;
    uint32_t delay_ms = 120, capacity = 8;
};

Settings Parse(int argc, char** argv) {
    Settings s;
    for (int i = 1; i < argc; ++i) {
        const std::string key = argv[i];
        if (++i == argc) throw std::invalid_argument("missing value for " + key);
        if (key == "--size") s.size = Number(argv[i], 32, transport::ShmConf::MaxMessageSize());
        else if (key == "--count") s.count = Number(argv[i], 1, 100000);
        else if (key == "--warmup") s.warmup = Number(argv[i], 0, 10000);
        else if (key == "--rate") s.rate = Number(argv[i], 1, 10000);
        else if (key == "--delay-ms") s.delay_ms = Number(argv[i], 0, 1000);
        else if (key == "--fanout-wait-capacity") s.capacity = Number(argv[i], 0, 65536);
        else throw std::invalid_argument("unknown option " + key);
    }
    s.topic = "/cmw/benchmark/fanout/" + std::to_string(getpid()) + "/" +
              std::to_string(MonotonicNs());
    return s;
}

// Frame size includes the sequence number and both monotonic timestamps.
struct Header {
    uint64_t sequence, stamp_ns, deadline_ns;
};

bool Send(const Settings& s, Control& peer) {
    auto node = CreateNode("camera_" + std::to_string(getpid()));
    auto tx = node->CreateZeroCopyPublisher(s.topic);
    if (!tx || peer.Read() != "ready") throw std::runtime_error("fanout setup failed");
    auto publish = [&](uint64_t sequence, uint64_t deadline) {
        auto loan = tx->Loan(s.size);
        if (!loan) throw std::runtime_error("SHM loan failed");
        FillPayload(loan.data() + sizeof(Header), s.size - sizeof(Header), sequence);
        const Header header{sequence, MonotonicNs(), deadline};
        std::memcpy(loan.data(), &header, sizeof(header));
        if (!tx->Publish(std::move(loan))) throw std::runtime_error("publish failed");
    };
    for (uint64_t i = 1; i <= s.warmup; ++i) {
        publish(i, 0);  // Only warm-up frames have no deadline.
        if (peer.Read() != std::to_string(i)) throw std::runtime_error("warm-up failed");
    }
    const auto start = MonotonicNs();
    auto progress = start;
    auto due = [&](uint64_t i) { return start + i * 1000000000ULL / s.rate; };
    for (uint64_t i = 1; i <= s.count; ++i) {
        std::this_thread::sleep_until(Clock::time_point(Nanoseconds(due(i - 1))));
        publish(i, due(i));
        if (MonotonicNs() - progress > 5000000000ULL) {
            peer.Send("progress");
            progress = MonotonicNs();
        }
    }
    peer.Send("sent");
    return peer.Read() == "drained";
}

struct Consumer {
    Consumer(const Settings& settings, bool recorder)
        : s(settings), slow(recorder), stats(settings.count, 1) {}

    void Handle(const Loan& frame) {
        const auto entry = MonotonicNs();
        Header h{};
        const bool sized = frame && frame->size() == s.size;
        if (sized) std::memcpy(&h, frame->data(), sizeof(h));
        if (slow && h.deadline_ns && h.sequence % 10 == 1 && s.delay_ms) {
            ++pauses;
            // Deliberately occupy this worker and retain the loan. No mutex
            // shared with the fast callback is held during the pause.
            std::this_thread::sleep_for(std::chrono::milliseconds(s.delay_ms));
        }
        const bool valid = sized && h.stamp_ns && h.stamp_ns <= entry &&
            CheckPayload(frame->data() + sizeof(h), s.size - sizeof(h), h.sequence);
        if (!h.deadline_ns) {
            std::lock_guard<std::mutex> lock(mutex);
            if (valid && h.sequence == warmed + 1 && warmed < s.warmup) ++warmed;
            else bad_warmup = true;
            changed.notify_one();
            return;
        }

        // Each Node subscription is serial. Read these fields only after Shutdown.
        if (!completed.load()) worker = std::this_thread::get_id();
        const auto before = stats.Received();
        stats.Record(0, valid ? h.sequence : 0, entry - h.stamp_ns);
        if (stats.Received() != before && entry <= h.deadline_ns) ++on_time;
        ++completed;
    }

    void WaitWarm(uint64_t i) {
        std::unique_lock<std::mutex> lock(mutex);
        if (!changed.wait_for(lock, 5s, [&] { return warmed == i || bad_warmup; }) || bad_warmup)
            throw std::runtime_error("missing or corrupt warm-up frame");
    }

    bool Drained(const PendingQueueStats& q) const {
        return completed.load() + q.Dropped() >= s.count;
    }

    bool Validate(const PendingQueueStats& q, const Summary& summary) const {
        // Both callbacks acknowledged every warm-up frame, so no warm-up
        // sample can contribute a drop, a queue-full event or a timeout.
        return !bad_warmup && !summary.duplicates && !summary.out_of_order && !summary.invalid &&
               summary.received && q.received == s.count + s.warmup &&
               q.dequeued == summary.received + s.warmup && !q.pending && !q.waiting &&
               summary.lost == q.Dropped() &&
               q.Dropped() == (slow ? q.dropped_timeout + q.dropped_overload : q.dropped_oldest);
    }

    const Settings& s;
    const bool slow;
    DeliveryStats stats;
    std::thread::id worker;
    uint64_t pauses = 0, on_time = 0;
    std::atomic<uint64_t> completed{0};
    std::mutex mutex;
    std::condition_variable changed;
    uint64_t warmed = 0;
    bool bad_warmup = false;
};

bool Receive(const Settings& s, Control& peer) {
    const auto workers = scheduler::Instance()->TaskPoolSize();
    if (workers != 2) throw std::runtime_error("use the default two Classic workers");
    const auto suffix = std::to_string(getpid());
    auto recorder = CreateNode("recorder_" + suffix);
    auto controller = CreateNode("controller_" + suffix);
    auto slow = std::make_shared<Consumer>(s, true);
    auto fast = std::make_shared<Consumer>(s, false);
    SubscriberConfig config;
    config.channel_name = s.topic;
    config.transport_mode = SHM_ZERO_COPY;
    config.pending_queue_size = 1;
    config.block_timeout_ms = 100;
    config.fanout_wait_capacity = s.capacity;
    config.overflow_policy = OverflowPolicy::BLOCK;
    // Register the slow reader first in both runs to fix the dispatch order.
    auto slow_sub = recorder->CreateZeroCopySubscriber(
        config, [slow](const Loan& f) { slow->Handle(f); });
    config.overflow_policy = OverflowPolicy::KEEP_LATEST;
    config.fanout_wait_capacity = DEFAULT_FANOUT_WAIT_CAPACITY;
    auto fast_sub = controller->CreateZeroCopySubscriber(
        config, [fast](const Loan& f) { fast->Handle(f); });
    if (!slow_sub || !fast_sub) throw std::runtime_error("could not register both subscribers");
    peer.Send("ready");
    for (uint64_t i = 1; i <= s.warmup; ++i) {
        slow->WaitWarm(i);
        fast->WaitWarm(i);
        peer.Send(std::to_string(i));
    }
    std::string line;
    do { line = peer.Read(); } while (line == "progress");
    if (line != "sent") throw std::runtime_error("missing send barrier");
    // The last sample may be discarded without a callback. A dequeued frame
    // may also still be in the middle of a simulated recording pause.
    const auto deadline = Clock::now() + 10s;
    while (!slow->Drained(slow_sub->GetPendingQueueStats()) ||
           !fast->Drained(fast_sub->GetPendingQueueStats())) {
        if (Clock::now() >= deadline) throw std::runtime_error("drain timed out");
        std::this_thread::sleep_for(1ms);
    }
    slow_sub->Shutdown();
    fast_sub->Shutdown();
    peer.Send("drained");
    const auto sq = slow_sub->GetPendingQueueStats();
    const auto fq = fast_sub->GetPendingQueueStats();
    const auto ss = slow->stats.Summarize(0), fs = fast->stats.Summarize(0);
    const bool ok = slow->Validate(sq, ss) && fast->Validate(fq, fs) && slow->worker != fast->worker;
    std::cout << "node_fanout size=" << s.size << " count=" << s.count << " warmup=" << s.warmup
              << " rate=" << s.rate << " delay_ms=" << s.delay_ms
              << " fanout_wait_capacity=" << s.capacity << " workers=" << workers
              << " sent=" << s.count << " fast_received=" << fs.received
              << " fast_on_time=" << fast->on_time << " fast_dropped=" << fq.Dropped()
              << " fast_p50_ns=" << fs.p50_ns << " fast_p99_ns=" << fs.p99_ns
              << " fast_max_ns=" << fs.max_ns << " slow_received=" << ss.received
              << " slow_dropped=" << sq.Dropped() << " slow_blocked=" << sq.blocked
              << " slow_timeout=" << sq.dropped_timeout << " slow_overload=" << sq.dropped_overload
              << " pauses=" << slow->pauses << " invalid=" << fs.invalid + ss.invalid
              << " duplicates=" << fs.duplicates + ss.duplicates
              << " out_of_order=" << fs.out_of_order + ss.out_of_order
              << " validation=full run_status=" << (ok ? "ok" : "failed") << std::endl;
    return ok;
}
}  // namespace
}  // namespace cmw_bench

int main(int argc, char** argv) {
    const char* usage = "cmw_benchmark_node_fanout [--fanout-wait-capacity N] [--delay-ms MS] "
                        "[--count N] [--warmup N] [--size BYTES] [--rate HZ]";
    if (argc == 2 && std::string(argv[1]) == "--help") {
        std::cout << usage << '\n';
        return 0;
    }
    try {
        return cmw_bench::RunNodeProcesses(cmw_bench::Parse(argc, argv), cmw_bench::Send,
                                           cmw_bench::Receive) ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n' << usage << '\n';
        return 2;
    }
}
