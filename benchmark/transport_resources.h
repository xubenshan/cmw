#ifndef CMW_BENCHMARK_TRANSPORT_RESOURCES_H_
#define CMW_BENCHMARK_TRANSPORT_RESOURCES_H_

#include <sys/resource.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <sstream>
#include <stdexcept>
#include <string>

namespace cmw_bench {

using Clock = std::chrono::steady_clock;
using Nanoseconds = std::chrono::nanoseconds;

inline uint64_t MonotonicNs() {
    return std::chrono::duration_cast<Nanoseconds>(Clock::now().time_since_epoch()).count();
}

struct Usage {
    uint64_t cpu_us = 0;
    uint64_t peak_rss_kib = 0;
    uint64_t voluntary = 0;
    uint64_t involuntary = 0;

    static Usage Now() {
        rusage r{};
        if (getrusage(RUSAGE_SELF, &r) != 0) throw std::runtime_error("getrusage failed");
        Usage u;
        u.cpu_us = (r.ru_utime.tv_sec + r.ru_stime.tv_sec) * 1000000ULL +
                   r.ru_utime.tv_usec + r.ru_stime.tv_usec;
        u.peak_rss_kib = r.ru_maxrss;  // Linux reports lifetime high-water RSS in KiB.
        u.voluntary = r.ru_nvcsw;
        u.involuntary = r.ru_nivcsw;
        return u;
    }

    Usage Since(const Usage& start) const {
        return {cpu_us - start.cpu_us, peak_rss_kib, voluntary - start.voluntary,
                involuntary - start.involuntary};
    }
};

struct SendReport {
    pid_t pid = 0;
    uint64_t start_ns = 0;
    uint64_t elapsed_ns = 0;
    Usage usage;

    std::string Encode() const {
        std::ostringstream out;
        out << "done " << pid << ' ' << start_ns << ' ' << elapsed_ns << ' '
            << usage.cpu_us << ' ' << usage.peak_rss_kib << ' '
            << usage.voluntary << ' ' << usage.involuntary;
        return out.str();
    }

    static SendReport Decode(const std::string& line) {
        SendReport r;
        std::string tag;
        std::istringstream in(line);
        if (!(in >> tag >> r.pid >> r.start_ns >> r.elapsed_ns >> r.usage.cpu_us >>
              r.usage.peak_rss_kib >> r.usage.voluntary >> r.usage.involuntary) ||
            tag != "done" || !in.eof() || r.pid <= 0 || !r.elapsed_ns) {
            throw std::runtime_error("invalid sender report");
        }
        return r;
    }
};

inline void PrintUsage(std::ostream& out, const char* name, const Usage& usage, uint64_t ns) {
    out << ' ' << name << "_cpu_us=" << usage.cpu_us
        << ' ' << name << "_cpu_pct=" << (ns ? 100000.0 * usage.cpu_us / ns : 0)
        << ' ' << name << "_peak_rss_kib=" << usage.peak_rss_kib
        << ' ' << name << "_nvcsw=" << usage.voluntary
        << ' ' << name << "_nivcsw=" << usage.involuntary;
}

}  // namespace cmw_bench
#endif
