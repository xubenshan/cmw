#ifndef CMW_BENCHMARK_TRANSPORT_OPTIONS_H_
#define CMW_BENCHMARK_TRANSPORT_OPTIONS_H_

#include <cstdint>
#include <sstream>
#include <stdexcept>
#include <string>

namespace cmw_bench {

struct Options {
    std::string transport;
    std::string mode = "process";
    std::string listen;
    std::string connect;
    uint64_t bytes = 1024;
    uint64_t count = 1000;
    uint64_t consumers = 1;
    uint64_t rate = 0;
    uint64_t depth = 2;  // Match the CMW RTPS KEEP_LAST default.
    uint64_t slow_us = 0;
    uint64_t drain_ms = 1000;
    bool strict = false;
    bool synced_clocks = false;
    bool fill = false;

    bool Remote() const { return !listen.empty() || !connect.empty(); }
    bool ZeroCopy() const { return transport == "shm_zero_copy"; }
    bool SharedMemory() const { return transport == "shm" || ZeroCopy(); }

    // Peers must agree on the workload before allocating any CMW endpoints.
    std::string Signature() const {
        std::ostringstream out;
        out << "cmw1 " << transport << ' ' << bytes << ' ' << count << ' '
            << consumers << ' ' << rate << ' ' << slow_us << ' ' << drain_ms
            << ' ' << depth << ' ' << strict << ' ' << synced_clocks;
        if (fill) out << " fill";
        return out.str();
    }
};

inline uint64_t Number(const std::string& input, uint64_t min, uint64_t max) {
    if (input.empty() || input.size() > 19 ||
        input.find_first_not_of("0123456789") != std::string::npos) {
        throw std::invalid_argument("expected an unsigned integer, got " + input);
    }
    const auto value = std::stoull(input);
    if (value < min || value > max) {
        throw std::invalid_argument("value out of range: " + input);
    }
    return value;
}

inline Options ParseOptions(int argc, char** argv) {
    Options opt;
    if (argc >= 2) opt.transport = argv[1];
#ifdef CMW_BENCHMARK_ROS2
    if (opt.transport != "ros2") {
        throw std::invalid_argument("choose ros2");
    }
#else
    if (!opt.SharedMemory() && opt.transport != "rtps") {
        throw std::invalid_argument("choose shm, shm_zero_copy or rtps");
    }
#endif
    opt.fill = opt.ZeroCopy();
    bool mode_set = false;
    for (int i = 2; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--strict") {
            opt.strict = true;
            continue;
        }
        if (arg == "--fill") {
            if (!opt.SharedMemory()) throw std::invalid_argument("--fill requires SHM");
            opt.fill = true;
            continue;
        }
        if (arg == "--synced-clocks") {
            opt.synced_clocks = true;
            continue;
        }
        if (++i == argc || !*argv[i]) {
            throw std::invalid_argument("missing argument for " + arg);
        }
        const std::string value = argv[i];
        if (arg == "--mode") {
            mode_set = true;
            opt.mode = value;
        } else if (arg == "--size") {
            opt.bytes = Number(value, 1, 4 * 1024 * 1024);
        } else if (arg == "--count") {
            opt.count = Number(value, 1, 16000000);
        } else if (arg == "--consumers") {
            opt.consumers = Number(value, 1, 8);
        } else if (arg == "--rate") {
            opt.rate = Number(value, 0, 1000000);
        } else if (arg == "--depth" && !opt.SharedMemory()) {
            opt.depth = Number(value, 1, 64);
        } else if (arg == "--slow-us") {
            opt.slow_us = Number(value, 0, 1000000);
        } else if (arg == "--drain-ms") {
            opt.drain_ms = Number(value, 1, 60000);
        } else if (arg == "--listen") {
            opt.listen = value;
        } else if (arg == "--connect") {
            opt.connect = value;
        } else {
            throw std::invalid_argument("unknown option " + arg);
        }
    }
    if (opt.count * opt.consumers > 16000000) {
        throw std::invalid_argument("limit count times consumers to 16000000");
    }
    if (opt.Remote()) {
        if (mode_set || opt.SharedMemory() || (!opt.listen.empty() && !opt.connect.empty())) {
            throw std::invalid_argument("use one remote role with DDS and no --mode");
        }
        opt.mode = "remote";
    } else if (opt.synced_clocks || (opt.mode != "local" && opt.mode != "process")) {
        throw std::invalid_argument("use local or process without --synced-clocks");
    }
    return opt;
}

}  // namespace cmw_bench
#endif
