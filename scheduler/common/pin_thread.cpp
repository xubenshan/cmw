#include <cmw/scheduler/common/pin_thread.h>

#include <pthread.h>
#include <sched.h>
#include <sys/resource.h>

#include <cerrno>
#include <cctype>
#include <sstream>
#include <system_error>

#include <cmw/common/log.h>

namespace hnu {
namespace cmw {
namespace scheduler {
namespace {

bool Failed(const char* operation, pthread_t thread, int error) {
    AWARN << operation << " failed for thread " << thread << " ("
          << error << ", " << std::generic_category().message(error) << ")";
    return false;
}

bool ApplyAffinity(pthread_t thread, const std::vector<int>& cpus) {
    if (cpus.empty()) return true;
    cpu_set_t requested, previous, actual;
    CPU_ZERO(&requested);
    for (int cpu : cpus) {
        if (cpu < 0 || cpu >= CPU_SETSIZE) {
            AWARN << "Invalid CPU index " << cpu;
            return false;
        }
        CPU_SET(cpu, &requested);
    }
    int rc = pthread_getaffinity_np(thread, sizeof(previous), &previous);
    if (rc) return Failed("pthread_getaffinity_np", thread, rc);
    rc = pthread_setaffinity_np(thread, sizeof(requested), &requested);
    if (rc) return Failed("pthread_setaffinity_np", thread, rc);

    // Linux can silently intersect the requested mask with online CPUs and
    // cgroup limits. Avoid unexpectedly pinning a whole group to a subset.
    rc = pthread_getaffinity_np(thread, sizeof(actual), &actual);
    if (rc || !CPU_EQUAL(&requested, &actual)) {
        if (rc) Failed("pthread_getaffinity_np", thread, rc);
        AWARN << "CPU affinity verification failed for thread " << thread
              << ", restoring previous CPU set";
        rc = pthread_setaffinity_np(thread, sizeof(previous), &previous);
        if (rc) Failed("restore affinity", thread, rc);
        return false;
    }
    return true;
}

}  // namespace

bool ParseCpuset(const std::string& str, std::vector<int>* cpuset) {
    if (!cpuset) return false;
    cpuset->clear();
    if (str.empty()) return true;

    std::istringstream input(str);
    auto index = [&](int* cpu) {
        input >> std::ws;
        return std::isdigit(input.peek()) && (input >> *cpu) && *cpu < CPU_SETSIZE;
    };
    auto invalid = [&] {
        AWARN << "Invalid CPU set '" << str << "', keeping inherited affinity";
        return false;
    };
    std::vector<int> parsed;
    cpu_set_t seen;
    CPU_ZERO(&seen);
    for (;;) {
        int first;
        if (!index(&first)) return invalid();
        int last = first;
        input >> std::ws;
        if (input.peek() == '-') {
            input.get();
            if (!index(&last) || last < first) return invalid();
            input >> std::ws;
        }
        // Keep first occurrence order for 1to1 mapping, including overlaps.
        for (int cpu = first; cpu <= last; ++cpu) {
            if (CPU_ISSET(cpu, &seen)) continue;
            CPU_SET(cpu, &seen);
            parsed.push_back(cpu);
        }
        if (input.eof()) break;
        if (input.get() != ',') return invalid();
    }
    cpuset->swap(parsed);
    return true;
}

bool SetCurrentThreadAffinity(const std::vector<int>& cpus) {
    return ApplyAffinity(pthread_self(), cpus);
}

bool SetSchedAffinity(std::thread* thread, const std::vector<int>& cpus,
                      const std::string& affinity, int cpu_id) {
    if (!thread || !thread->joinable()) {
        AWARN << "CPU affinity requires a running thread";
        return false;
    }
    if (affinity.empty() || affinity == "range") {
        return ApplyAffinity(thread->native_handle(), cpus);
    }
    if (affinity != "1to1") {
        AWARN << "Unknown CPU affinity mode '" << affinity << "'";
        return false;
    }
    if (cpu_id < 0 || static_cast<size_t>(cpu_id) >= cpus.size()) {
        AWARN << "No CPU assigned to worker " << cpu_id << " in 1to1 mode";
        return false;
    }
    return ApplyAffinity(thread->native_handle(), {cpus[cpu_id]});
}

bool SetSchedPolicy(std::thread* thread, const std::string& policy,
                    int priority, pid_t tid) {
    if (policy.empty()) return true;
    if (!thread || !thread->joinable()) {
        AWARN << "Scheduling policy requires a running thread";
        return false;
    }
    const auto handle = thread->native_handle();
    int mode;
    sched_param params{};
    if (policy == "SCHED_FIFO" || policy == "SCHED_RR") {
        mode = policy == "SCHED_FIFO" ? SCHED_FIFO : SCHED_RR;
        const int minimum = sched_get_priority_min(mode);
        const int maximum = sched_get_priority_max(mode);
        if (minimum < 0 || maximum < 0 || priority < minimum || priority > maximum) {
            AWARN << "Invalid " << policy << " priority " << priority
                  << ", expected " << minimum << " to " << maximum;
            return false;
        }
        params.sched_priority = priority;
    } else if (policy == "SCHED_OTHER") {
        mode = SCHED_OTHER;
        if (priority < -20 || priority > 19 || (priority != 0 && tid <= 0)) {
            AWARN << "SCHED_OTHER expects a nice value in [-20, 19] and a"
                     " positive Linux TID for nonzero nice values";
            return false;
        }
    } else {
        AWARN << "Unknown scheduling policy '" << policy << "'";
        return false;
    }

    int rc = pthread_setschedparam(handle, mode, &params);
    if (rc) {
        AWARN << "Cannot apply " << policy << " priority " << priority
              << " to thread " << handle << " (" << rc << ", "
              << std::generic_category().message(rc) << "), keeping previous policy";
        return false;
    }
    int actual;
    sched_param effective{};
    rc = pthread_getschedparam(handle, &actual, &effective);
    if (rc) return Failed("pthread_getschedparam", handle, rc);
    if (actual != mode || effective.sched_priority != params.sched_priority) {
        AWARN << "Scheduling policy verification failed for thread " << handle;
        return false;
    }
    if (mode == SCHED_OTHER && tid > 0) {
        if (setpriority(PRIO_PROCESS, tid, priority) != 0) {
            return Failed("setpriority", handle, errno);
        }
        errno = 0;
        const auto nice = getpriority(PRIO_PROCESS, tid);
        if (errno) return Failed("getpriority", handle, errno);
        if (nice != priority) {
            AWARN << "Expected nice " << priority << " for TID " << tid << ", got " << nice;
            return false;
        }
    }
    return true;
}

}  // namespace scheduler
}  // namespace cmw
}  // namespace hnu
