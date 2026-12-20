#include <cmw/scheduler/common/pin_thread.h>

#include <pthread.h>
#include <sched.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <fstream>
#include <future>
#include <iostream>
#include <vector>

#include <cmw/common/log.h>
#include <cmw/scheduler/scheduler_factory.h>

namespace {
using namespace hnu::cmw::scheduler;

#define CHECK(condition) do { if (!(condition)) { \
    std::cerr << __LINE__ << " failed: " << #condition << '\n'; return false; \
} } while (false)

bool CheckParser() {
    std::vector<int> ids;
    CHECK(ParseCpuset(" 3, 0 - 2, 8 ", &ids));
    CHECK(ids == std::vector<int>({3, 0, 1, 2, 8}));
    CHECK(ParseCpuset("3,1-3,1", &ids) && ids == std::vector<int>({3, 1, 2}));
    CHECK(ParseCpuset("", &ids) && ids.empty());
    for (const auto& text : {"0,", "0,,1", "x", "2x", "-1", "3-2", "3-", "1-2-3",
                             "1,2x", "1 2", "1,99999999999999999999999"}) {
        ids.push_back(1);
        CHECK(!ParseCpuset(text, &ids) && ids.empty());
    }
    CHECK(!ParseCpuset(std::to_string(CPU_SETSIZE), &ids) && ids.empty());
    CHECK(ParseCpuset(std::to_string(CPU_SETSIZE - 1), &ids));
    CHECK(ids.size() == 1 && ids.front() == CPU_SETSIZE - 1);
    return true;
}

bool CheckAffinity(std::thread& worker) {
    const auto handle = worker.native_handle();
    cpu_set_t initial;
    CHECK(!pthread_getaffinity_np(handle, sizeof(initial), &initial));
    std::vector<int> available;
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(cpu, &initial)) available.push_back(cpu);
    }
    CHECK(!available.empty());
    auto matches = [&](const std::vector<int>& cpus) {
        cpu_set_t actual;
        if (pthread_getaffinity_np(handle, sizeof(actual), &actual) ||
            CPU_COUNT(&actual) != static_cast<int>(cpus.size())) return false;
        for (int cpu : cpus) if (!CPU_ISSET(cpu, &actual)) return false;
        return true;
    };

    std::vector<int> group{available.front()};
    if (available.size() > 1) group.push_back(available.back());
    CHECK(SetSchedAffinity(&worker, {group.back()}, "range"));
    CHECK(matches({group.back()}));
    CHECK(SetSchedAffinity(&worker, group, "range") && matches(group));
    CHECK(SetSchedAffinity(&worker, group, "1to1", 0) && matches({group.front()}));
    if (group.size() > 1) {
        CHECK(SetSchedAffinity(&worker, group, "1to1", 1) && matches({group.back()}));
    }
    CHECK(SetSchedAffinity(&worker, group, "") && matches(group));
    CHECK(!SetSchedAffinity(&worker, group, "unknown"));
    CHECK(!SetSchedAffinity(&worker, group, "1to1", -1));
    CHECK(!SetSchedAffinity(&worker, group, "1to1", group.size()));
    CHECK(!SetSchedAffinity(&worker, {-1}, "range"));
    CHECK(!SetSchedAffinity(&worker, {CPU_SETSIZE}, "range"));
    CHECK(matches(group));
    // Exercise silent mask clipping only when this CPU really is unavailable.
    const int high = CPU_SETSIZE - 1;
    cpu_set_t probe;
    CPU_ZERO(&probe);
    CPU_SET(high, &probe);
    if (pthread_setaffinity_np(handle, sizeof(probe), &probe) == EINVAL) {
        CHECK(!SetSchedAffinity(&worker, {group.front(), high}, "range"));
        CHECK(matches(group));
    }
    CHECK(SetSchedAffinity(&worker, available, "range") && matches(available));
    return true;
}

bool CheckPolicy(std::thread& worker, pid_t tid) {
    const auto handle = worker.native_handle();
    int policy;
    sched_param param{};
    auto matches = [&](int expected, int priority) {
        return !pthread_getschedparam(handle, &policy, &param) &&
               policy == expected && param.sched_priority == priority;
    };

    CHECK(!SetSchedPolicy(&worker, "invalid", 0, tid));
    CHECK(!SetSchedPolicy(&worker, "SCHED_OTHER", 20, tid));
    CHECK(!SetSchedPolicy(&worker, "SCHED_OTHER", -21, tid));
    CHECK(!SetSchedPolicy(&worker, "SCHED_OTHER", 1));
    errno = 0;
    const int initial = getpriority(PRIO_PROCESS, tid);
    CHECK(errno == 0);
    const int nice = std::min(19, initial + 1);
    CHECK(SetSchedPolicy(&worker, "SCHED_OTHER", nice, tid));
    CHECK(matches(SCHED_OTHER, 0));
    errno = 0;
    CHECK(getpriority(PRIO_PROCESS, tid) == nice && errno == 0);

    for (int mode : {SCHED_FIFO, SCHED_RR}) {
        const auto name = mode == SCHED_FIFO ? "SCHED_FIFO" : "SCHED_RR";
        const int minimum = sched_get_priority_min(mode);
        CHECK(!SetSchedPolicy(&worker, name, minimum - 1, tid));
        CHECK(!SetSchedPolicy(&worker, name, sched_get_priority_max(mode) + 1, tid));
        CHECK(matches(SCHED_OTHER, 0));

        // Probe permission on this blocked helper. A privileged run must also
        // exercise the success path. A denied change must leave it runnable.
        sched_param trial{};
        trial.sched_priority = minimum;
        const int rc = pthread_setschedparam(handle, mode, &trial);
        if (rc == 0) {
            CHECK(SetSchedPolicy(&worker, "SCHED_OTHER", nice, tid));
            CHECK(SetSchedPolicy(&worker, name, minimum, tid));
            CHECK(matches(mode, minimum));
            CHECK(SetSchedPolicy(&worker, "SCHED_OTHER", nice, tid));
        } else {
            CHECK(rc == EPERM || rc == EACCES);
            CHECK(!SetSchedPolicy(&worker, name, minimum, tid));
            CHECK(matches(SCHED_OTHER, 0));
        }
    }
    return true;
}

// Verify the configuration reaches actual Classic workers on hosts with
// different CPU sets, including single-core CI and non-contiguous CPU lists.
bool CheckClassic() {
    cpu_set_t inherited;
    CHECK(sched_getaffinity(0, sizeof(inherited), &inherited) == 0);
    std::vector<int> cpus;
    for (int i = 0; i < CPU_SETSIZE; ++i) {
        if (CPU_ISSET(i, &inherited)) cpus.push_back(i);
    }
    CHECK(!cpus.empty());
    errno = 0;
    const int nice = std::min(19, getpriority(PRIO_PROCESS, 0) + 1);
    CHECK(!errno);
    char root[] = "/tmp/cmw-affinity-XXXXXX";
    CHECK(mkdtemp(root) && setenv("CMW_PATH", root, 1) == 0);
    const std::string dir = std::string(root) + "/conf";
    CHECK(mkdir(dir.c_str(), 0700) == 0);
    const auto path = dir + "/affinity_test.conf";
    std::ofstream out(path);
    out << R"({"scheduler_conf":{"policy":"classic","classic_conf":{"groups":[)"
        << R"({"name":"range","processor_num":1,"affinity":"range","cpuset":")"
        << cpus.back() << R"(","processor_policy":"SCHED_OTHER","processor_prio":)" << nice
        << R"(},{"name":"pin","processor_num":1,"affinity":"1to1","cpuset":")"
        << cpus.front() << "," << cpus.back() << R"(","tasks":[{"name":"pin"}]},)"
        << R"({"name":"short","processor_num":2,"affinity":"1to1","cpuset":")"
        << cpus.front() << R"(","tasks":[{"name":"short"}]}]}}})";
    out.close();
    CHECK(out);
    hnu::cmw::common::GlobalData::Instance()->SetProcessGroup("affinity_test");
    auto* scheduler = Instance();
    CHECK(unlink(path.c_str()) == 0 && rmdir(dir.c_str()) == 0 && rmdir(root) == 0);
    auto check = [&](const std::string& name, int cpu) {
        auto result = std::make_shared<std::promise<bool>>();
        auto future = result->get_future();
        if (!scheduler->CreateTask([result, cpu, name, nice, inherited] {
            cpu_set_t actual;
            bool ok = sched_getaffinity(0, sizeof(actual), &actual) == 0;
            ok = ok && (cpu < 0 ? CPU_EQUAL(&actual, &inherited) :
                        CPU_COUNT(&actual) == 1 && CPU_ISSET(cpu, &actual));
            if (name == "range") {
                errno = 0;
                ok = ok && getpriority(PRIO_PROCESS, 0) == nice && !errno;
            }
            result->set_value(ok);
        }, name)) return false;
        return future.wait_for(std::chrono::seconds(2)) == std::future_status::ready && future.get();
    };
    const bool valid = check("range", cpus.back()) && check("pin", cpus.front()) &&
                       check("short", -1);
    CleanUp();
    CHECK(valid);
    return true;
}
}  // namespace

int main() {
    Logger_Init("cmw_scheduler_affinity_test.log");
    if (!CheckParser()) return 1;
    std::promise<pid_t> started;
    std::promise<void> stop;
    auto done = stop.get_future();
    std::thread worker([&] {
        started.set_value(static_cast<pid_t>(syscall(SYS_gettid)));
        done.wait();
    });
    const auto tid = started.get_future().get();
    const bool ok = CheckAffinity(worker) && CheckPolicy(worker, tid);
    stop.set_value();
    worker.join();
    return ok && CheckClassic() ? 0 : 1;
}
