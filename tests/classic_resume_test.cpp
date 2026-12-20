#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

#include <sys/syscall.h>
#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/task/task.h>

namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;
using common::GlobalData;
using croutine::CRoutine;
using croutine::RoutineState;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return false; \
} } while (false)

// Query the kernel on every resume. The compiler can cache pthread_self().
long Tid() { return syscall(SYS_gettid); }

bool CheckResume(scheduler::Scheduler* sched, const std::string& name) {
    struct Progress {
        std::promise<void> started;
        std::promise<bool> finished;
    };
    auto progress = std::make_shared<Progress>();
    auto started = progress->started.get_future();
    auto finished = progress->finished.get_future();
    CHECK(sched->CreateTask([progress] {
        const auto tid = Tid();
        progress->started.set_value();
        CRoutine::Yield(RoutineState::IO_WAIT);
        bool same_thread = Tid() == tid;
        CRoutine::Yield(RoutineState::READY);
        same_thread &= Tid() == tid;
        SleepFor(1ms);
        progress->finished.set_value(same_thread && Tid() == tid);
    }, name));
    CHECK(started.wait_for(1s) == std::future_status::ready);
    // Allow both workers to park before delivering the external notification.
    std::this_thread::sleep_for(10ms);
    CHECK(sched->NotifyTask(GlobalData::GenerateHashId(name)));
    CHECK(finished.wait_for(1s) == std::future_status::ready && finished.get());
    CHECK(sched->RemoveTask(name));
    return true;
}

bool CheckBusyWorker(scheduler::Scheduler* sched) {
    auto started = std::make_shared<std::promise<void>>();
    auto entered = started->get_future();
    std::promise<void> release;
    auto gate = release.get_future().share();
    CHECK(sched->CreateTask([started, gate] {
        started->set_value();
        gate.wait_for(5s);
    }, "peer_a"));
    CHECK(entered.wait_for(1s) == std::future_status::ready);
    // The second registration would queue behind peer_a with blind rotation.
    CHECK(CheckResume(sched, "peer_b"));
    CHECK(CheckResume(sched, "peer_b"));
    release.set_value();
    CHECK(sched->RemoveTask("peer_a"));
    return true;
}
}  // namespace

int main() {
    if (!hnu::cmw::Init("cmw_classic_resume_test")) return 1;
    GlobalData::Instance()->SetProcessGroup("classic_test");
    auto* sched = hnu::cmw::scheduler::Instance();
    // The fixture has one worker for first and two shared by peer_a and peer_b.
    const bool ok = sched && sched->TaskPoolSize() == 1 &&
                    CheckResume(sched, "first") && CheckResume(sched, "peer_a") &&
                    CheckBusyWorker(sched);
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
