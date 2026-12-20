// No transport or Node threads. Measure the cost of parked Classic tasks,
// optionally with one coroutine repeatedly sleeping for a fixed interval.
#include "transport_options.h"
#include "transport_resources.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

#include <cmw/init.h>
#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/task/task.h>

namespace cmw_bench {
namespace {
using namespace std::chrono_literals;
using namespace hnu::cmw;

struct Settings {
    uint64_t duration_ms = 2000;
    uint64_t idle_tasks = 8;
    uint64_t timer_us = 0;
};

Settings Parse(int argc, char** argv) {
    Settings s;
    for (int i = 1; i < argc; ++i) {
        const std::string key = argv[i];
        if (++i == argc) throw std::invalid_argument("missing value for " + key);
        if (key == "--duration-ms") s.duration_ms = Number(argv[i], 10, 60000);
        else if (key == "--idle-tasks") s.idle_tasks = Number(argv[i], 1, 64);
        else if (key == "--timer-us") s.timer_us = Number(argv[i], 0, 1000000);
        else throw std::invalid_argument("unknown option " + key);
    }
    if (s.timer_us && (s.timer_us < 100 || s.timer_us * 2 > s.duration_ms * 1000))
        throw std::invalid_argument("timer must be 0 or 100 us to half the measurement window");
    return s;
}

struct Probe {
    std::atomic<uint64_t> ready{0};
    std::atomic<uint64_t> unexpected_wakes{0};
    std::atomic<uint64_t> start_ns{0};
    std::vector<uint64_t> sleeps;
};

bool Run(const Settings& s) {
    auto* sched = scheduler::Instance();
    if (!sched) throw std::runtime_error("scheduler unavailable");
    const auto workers = sched->TaskPoolSize();
    const auto probe = std::make_shared<Probe>();
    for (uint64_t i = 0; i < s.idle_tasks; ++i) {
        if (!sched->CreateTask([probe] {
                ++probe->ready;
                for (;;) {
                    croutine::CRoutine::Yield(croutine::RoutineState::DATA_WAIT);
                    ++probe->unexpected_wakes;
                }
            }, "classic_idle_" + std::to_string(i)))
            throw std::runtime_error("cannot create idle task");
    }

    const uint64_t duration_ns = s.duration_ms * 1000000;
    const uint64_t period_ns = s.timer_us * 1000;
    if (period_ns) {
        probe->sleeps.reserve(duration_ns / period_ns + 1);
        if (!sched->CreateTask([probe, duration_ns, delay = std::chrono::microseconds(s.timer_us)] {
                ++probe->ready;
                for (;;) {
                    const auto begin = MonotonicNs();
                    SleepFor(delay);
                    const auto end = MonotonicNs();
                    const auto start = probe->start_ns.load();
                    // Only include complete sleeps inside the measurement window.
                    if (!start || begin < start) continue;
                    if (end > start + duration_ns) return;
                    probe->sleeps.push_back(end - begin);
                }
            }, "classic_timer"))
            throw std::runtime_error("cannot create timer task");
    }

    const auto deadline = Clock::now() + 3s;
    while (probe->ready.load() != s.idle_tasks + (period_ns != 0)) {
        if (Clock::now() >= deadline) throw std::runtime_error("task startup timed out");
        std::this_thread::sleep_for(1ms);
    }
    std::this_thread::sleep_for(50ms);  // Exclude startup and initial notifications.
    const auto before = Usage::Now();
    const auto start = MonotonicNs();
    probe->start_ns.store(start);
    std::this_thread::sleep_until(Clock::time_point(Nanoseconds(start + duration_ns)));
    const auto elapsed = MonotonicNs() - start;
    const auto usage = Usage::Now().Since(before);
    Clear();  // Join workers before reading the timer's samples.

    auto& times = probe->sleeps;
    std::sort(times.begin(), times.end());
    const auto percentile = [&times](size_t p) -> uint64_t {
        return times.empty() ? 0 : times[(times.size() * p + 99) / 100 - 1];
    };
    const auto p50 = percentile(50), p99 = percentile(99);
    const auto early = std::lower_bound(times.begin(), times.end(), period_ns) - times.begin();
    std::cout << std::setprecision(10) << "classic workers=" << workers
              << " idle_tasks=" << s.idle_tasks << " duration_ms=" << s.duration_ms
              << " timer_us=" << s.timer_us << " elapsed_ns=" << elapsed
              << " cpu_us=" << usage.cpu_us << " cpu_pct=" << 100000.0 * usage.cpu_us / elapsed
              << " nvcsw=" << usage.voluntary << " nivcsw=" << usage.involuntary
              << " samples=" << times.size() << " sleep_p50_ns=" << p50 << " sleep_p99_ns=" << p99
              << " overshoot_p50_ns=" << (p50 > period_ns ? p50 - period_ns : 0)
              << " overshoot_p99_ns=" << (p99 > period_ns ? p99 - period_ns : 0)
              << " early=" << early << " unexpected_wakes=" << probe->unexpected_wakes.load()
              << std::endl;
    return !early && !probe->unexpected_wakes.load() && (!period_ns || !times.empty());
}

}  // namespace
}  // namespace cmw_bench

int main(int argc, char** argv) {
    try {
        const auto settings = cmw_bench::Parse(argc, argv);
        if (!hnu::cmw::Init("cmw_benchmark_classic")) return 1;
        hnu::cmw::logger::Logger::Instance()->level(hnu::cmw::logger::Logger::LOG_ERROR);
        return cmw_bench::Run(settings) ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << "Classic benchmark failed: " << e.what()
                  << "\nUsage: cmw_benchmark_classic [--duration-ms 10..60000] [--idle-tasks 1..64]"
                     " [--timer-us 0|100..1000000]\n";
        return 1;
    }
}
