#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/croutine/croutine.h>
#include <cmw/data/data_visitor_base.h>
#include <cmw/init.h>
#include <cmw/scheduler/policy/classic_context.h>
#include <cmw/scheduler/processor.h>
#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/task/task.h>

namespace {
using namespace hnu::cmw;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using common::GlobalData;
using croutine::CRoutine;
using croutine::RoutineState;
using scheduler::Scheduler;

#define CHECK(expr) do { if (!(expr)) { \
    std::cerr << __LINE__ << ": " << #expr << " failed\n"; return false; \
} } while (false)

template <typename Predicate>
bool Wait(Predicate ready, std::chrono::milliseconds timeout = 2s) {
    const auto end = Clock::now() + timeout;
    while (!ready()) {
        if (Clock::now() >= end) return false;
        std::this_thread::sleep_for(100us);
    }
    return true;
}

bool NotifyBeforeYield(Scheduler* sched, RoutineState state, int notifications,
                       bool mark_before_notify = true) {
    struct Gate {
        std::atomic<bool> armed{false}, release{false}, rearmed{false}, done{false};
    };
    auto gate = std::make_shared<Gate>();
    const std::string name = "classic_before_yield";
    CHECK(sched->CreateTask([gate, state, mark_before_notify] {
        if (mark_before_notify) CRoutine::GetCurrentRoutine()->set_state(state);
        gate->armed = true;
        // Keep ownership of the coroutine until every notification has arrived.
        if (!Wait([&] { return gate->release.load(); })) return;
        if (mark_before_notify) {
            CRoutine::Yield();
        } else {
            // A producer can enqueue work between the empty check and HangUp.
            CRoutine::Yield(state);
        }
        gate->rearmed = true;
        CRoutine::Yield(state);
        gate->done = true;
    }, name));
    CHECK(Wait([&] { return gate->armed.load(); }));
    const auto id = GlobalData::GenerateHashId(name);
    for (int i = 0; i < notifications; ++i) CHECK(sched->NotifyTask(id));
    std::this_thread::sleep_for(2ms);
    gate->release = true;
    CHECK(Wait([&] { return gate->rearmed.load(); }));
    // A burst before one yield must not spill into the next wait.
    std::this_thread::sleep_for(2ms);
    CHECK(!gate->done.load());
    CHECK(sched->NotifyTask(id));
    CHECK(Wait([&] { return gate->done.load(); }));
    CHECK(sched->RemoveTask(name));
    return true;
}

bool AsyncHandoff() {
    // Never enqueue a second job to rescue a missed wakeup of the first one.
    for (int i = 0; i < 100; ++i) {
        auto future = Async([i] { return i; });
        CHECK(future.wait_for(1s) == std::future_status::ready);
        CHECK(future.get() == i);
    }
    return true;
}

bool WakeSeveralWorkers(Scheduler* sched) {
    struct Batch {
        std::atomic<int> armed{0}, entered{0}, done{0};
        std::atomic<bool> timed_out{false};
    };
    auto batch = std::make_shared<Batch>();
    constexpr int count = 8;
    auto name = [](int i) { return "classic_batch_" + std::to_string(i); };
    for (int i = 0; i < count; ++i) {
        CHECK(sched->CreateTask([batch] {
            CRoutine::GetCurrentRoutine()->set_state(RoutineState::DATA_WAIT);
            ++batch->armed;
            CRoutine::Yield();
            ++batch->entered;
            // Block the first worker so a second one must process a wakeup.
            if (!Wait([&] { return batch->entered.load() >= 2; }, 1s)) {
                batch->timed_out = true;
            }
            ++batch->done;
        }, name(i)));
    }
    CHECK(Wait([&] { return batch->armed.load() == count; }));
    std::this_thread::sleep_for(5ms);
    for (int i = 0; i < count; ++i) {
        CHECK(sched->NotifyTask(GlobalData::GenerateHashId(name(i))));
    }
    CHECK(Wait([&] { return batch->done.load() == count; }));
    CHECK(!batch->timed_out);
    for (int i = 0; i < count; ++i) CHECK(sched->RemoveTask(name(i)));
    return true;
}

std::shared_ptr<CRoutine> MakeRoutine(const std::string& name,
                                     const croutine::RoutineFunc& func) {
    auto routine = std::make_shared<CRoutine>(func);
    routine->set_name(name);
    routine->set_id(GlobalData::RegisterTaskName(name));
    return routine;
}

bool ProcessorSnapshots() {
    auto context = std::make_shared<scheduler::ClassicContext>();
    scheduler::Processor worker;
    worker.BindContext(context);
    const auto tid = worker.Tid().load();
    auto idle = worker.ProcSnapshot();
    CHECK(idle->processor_id == tid && !idle->execute_start_time && idle->routine_name.empty());

    // Keep the worker in each routine while the observer takes a snapshot.
    // Retaining an earlier result must not expose subsequent task switches.
    auto stage = std::make_shared<std::atomic<int>>(0);
    auto run = [stage](int step) {
        *stage = step;
        Wait([&] { return stage->load() != step; });
    };
    auto first = MakeRoutine(std::string(128, 'a'), [run] { run(1); });
    auto second = MakeRoutine("short", [run] { run(3); });
    CHECK(first->Acquire() && second->Acquire());
    context->Add(first);
    context->Add(second);
    CHECK(Wait([&] { return stage->load() == 1; }));
    auto snap = worker.ProcSnapshot();
    const auto start = snap->execute_start_time.load();
    CHECK(start && snap->processor_id == tid && snap->routine_name == first->name());
    CHECK(!idle->execute_start_time && idle->routine_name.empty());
    *stage = 2;
    CHECK(Wait([&] { return stage->load() == 3; }));
    auto next = worker.ProcSnapshot();
    CHECK(next->execute_start_time && next->routine_name == second->name());
    *stage = 4;
    CHECK(Wait([&] { return !worker.ProcSnapshot()->execute_start_time; }));
    CHECK(worker.ProcSnapshot()->routine_name.empty());
    CHECK(snap->execute_start_time == start && snap->routine_name == first->name());
    CHECK(next->execute_start_time && next->routine_name == second->name());
    CHECK(context->RemoveCRoutine(first) && context->RemoveCRoutine(second));
    return true;
}

bool DispatchSuspended(Scheduler* sched) {
    for (auto state : {RoutineState::IO_WAIT, RoutineState::SLEEP}) {
        auto routine = MakeRoutine("classic_suspended", [state] {
            if (state == RoutineState::SLEEP) SleepFor(1h);
            else CRoutine::Yield(state);
        });
        CHECK(routine->Resume() == state);
        CHECK(sched->DispatchTask(routine));
        if (state == RoutineState::SLEEP) {
            // An ordinary data notification must not interrupt a timer.
            CHECK(sched->NotifyTask(routine->id()));
        }
        CHECK(!Wait([&] { return routine->state() != state; }, 5ms));
        routine->Wake();
        CHECK(Wait([&] { return routine->state() == RoutineState::FINISHED; }));
        CHECK(sched->RemoveTask(routine->name()));
    }
    auto finished = MakeRoutine("classic_finished", [] {});
    CHECK(finished->Resume() == RoutineState::FINISHED);
    CHECK(!sched->DispatchTask(finished));
    return true;
}

bool StaleVisitor(Scheduler* sched) {
    struct Visitor : data::DataVisitorBase {
        void Trigger() { notifier_->callback(); }
    };
    const std::string name = "classic_visitor";
    auto previous = std::make_shared<Visitor>();
    auto current = std::make_shared<Visitor>();
    auto step = std::make_shared<std::atomic<int>>(0);
    auto task = [step] {
        CRoutine::GetCurrentRoutine()->set_state(RoutineState::DATA_WAIT);
        ++*step;
        CRoutine::Yield();
        ++*step;
    };
    CHECK(sched->CreateTask(task, name, previous));
    CHECK(Wait([&] { return step->load() == 1; }));
    previous->Trigger();
    CHECK(Wait([&] { return step->load() == 2; }));
    CHECK(sched->RemoveTask(name));
    CHECK(sched->CreateTask(task, name, current));
    CHECK(Wait([&] { return step->load() == 3; }));
    previous->Trigger();
    CHECK(!Wait([&] { return step->load() != 3; }, 10ms));
    current->Trigger();
    CHECK(Wait([&] { return step->load() == 4; }));
    CHECK(sched->RemoveTask(name));
    return true;
}

bool TimersAndRemoval(Scheduler* sched) {
    auto unexpected = std::make_shared<std::atomic<bool>>(false);
    auto long_timer = MakeRoutine("classic_long_timer", [unexpected] {
        SleepFor(1h);
        *unexpected = true;
    });
    CHECK(sched->DispatchTask(long_timer));
    CHECK(Wait([&] { return long_timer->state() == RoutineState::SLEEP; }));

    const std::string name = "classic_replace_timer";
    auto old = MakeRoutine(name, [unexpected] {
        SleepFor(50ms);
        *unexpected = true;
    });
    CHECK(sched->DispatchTask(old));
    CHECK(Wait([&] { return old->state() == RoutineState::SLEEP; }));
    CHECK(sched->RemoveTask(name));
    CHECK(!sched->NotifyTask(old->id()));
    auto replacement = MakeRoutine(name, [] { CRoutine::Yield(RoutineState::IO_WAIT); });
    CHECK(sched->DispatchTask(replacement));
    CHECK(Wait([&] { return replacement->state() == RoutineState::IO_WAIT; }));

    // These deadlines precede the hour-long sleep and span the removed timer.
    auto timer = MakeRoutine("classic_short_timer", [unexpected] {
        for (auto delay : {250us, 75000us}) {
            const auto start = Clock::now();
            SleepFor(delay);
            if (Clock::now() - start < delay) *unexpected = true;
        }
    });
    CHECK(sched->DispatchTask(timer));
    CHECK(Wait([&] { return timer->state() == RoutineState::SLEEP; }));
    // One busy worker must not prevent another from servicing a deadline.
    auto busy = MakeRoutine("classic_busy", [timer, unexpected] {
        if (!Wait([&] { return timer->state() == RoutineState::FINISHED; }, 1s)) {
            *unexpected = true;
        }
    });
    busy->set_priority(10);
    CHECK(sched->DispatchTask(busy));
    CHECK(Wait([&] { return busy->state() == RoutineState::FINISHED; }));
    CHECK(!unexpected->load());
    CHECK(timer->state() == RoutineState::FINISHED);
    CHECK(replacement->state() == RoutineState::IO_WAIT);
    CHECK(sched->NotifyTask(replacement->id()));
    CHECK(Wait([&] { return replacement->state() == RoutineState::FINISHED; }));
    CHECK(sched->RemoveTask(name));
    CHECK(sched->RemoveTask(busy->name()));
    CHECK(sched->RemoveTask(timer->name()));
    // Leave the worker group parked on a distant deadline for the shutdown test.
    CHECK(long_timer->state() == RoutineState::SLEEP);
    return true;
}

bool RemovalCycle(Scheduler* sched, const std::vector<std::string>& names) {
    struct State {
        std::atomic<size_t> entered{0}, removed{0};
        std::atomic<bool> resumed{false};
    };
    auto state = std::make_shared<State>();
    const auto count = names.size();
    std::vector<std::weak_ptr<CRoutine>> tasks;
    for (size_t i = 0; i < count; ++i) {
        const auto next = names[(i + 1) % count];
        auto task = MakeRoutine(names[i], [sched, state, count, next] {
            ++state->entered;
            if (!Wait([&] { return state->entered == count; })) return;
            if (sched->RemoveTask(next)) ++state->removed;
            CRoutine::Yield(RoutineState::READY);
            state->resumed = true;
        });
        tasks.emplace_back(task);
        CHECK(sched->DispatchTask(task));
    }
    CHECK(Wait([&] { return state->removed == count; }));
    for (const auto& task : tasks) CHECK(Wait([&] { return task.expired(); }));
    CHECK(!state->resumed);
    return true;
}

bool OneWayRemoval(Scheduler* sched) {
    // A non-cyclic caller must still wait until the target stops using its data.
    auto gate = std::make_shared<std::atomic<bool>>(false);
    auto returned = std::make_shared<std::atomic<bool>>(false);
    auto target = MakeRoutine("peer_a", [gate] {
        *gate = true;
        Wait([&] { return !gate->load(); });
    });
    CHECK(sched->DispatchTask(target));
    CHECK(Wait([&] { return gate->load(); }));
    CHECK(sched->CreateTask([sched, returned] {
        *returned = sched->RemoveTask("peer_a");
    }, "peer_b"));
    CHECK(Wait([&] { return target->stopped(); }));
    CHECK(!Wait([&] { return returned->load(); }, 10ms));
    *gate = false;
    CHECK(Wait([&] { return returned->load(); }));
    CHECK(sched->RemoveTask("peer_b"));
    return true;
}

bool GroupsAndPriorities(Scheduler* sched) {
    // The first group has one worker. The second inherits the two-worker
    // fallback and must make progress while that first worker is blocked.
    CHECK(sched->TaskPoolSize() == 1);
    // Reuse the same names after each round, including across worker groups.
    CHECK(OneWayRemoval(sched));
    CHECK(RemovalCycle(sched, {"peer_a", "peer_b"}));
    CHECK(RemovalCycle(sched, {"first", "peer_a", "peer_b"}));
    struct State {
        std::atomic<bool> busy{false}, release{false}, timeout{false};
        std::atomic<int> peers{0}, order{0};
    };
    auto state = std::make_shared<State>();
    CHECK(sched->CreateTask([state] {
        state->busy = true;
        if (!Wait([&] { return state->release.load(); })) state->timeout = true;
    }, "gate"));
    CHECK(Wait([&] { return state->busy.load(); }));
    auto record = [state](int digit) { state->order = state->order * 10 + digit; };
    CHECK(sched->CreateTask([record] { record(4); }, "last"));
    CHECK(sched->CreateTask([record] {
        record(1);
        CRoutine::Yield(RoutineState::READY);
        record(3);
    }, "first"));
    CHECK(sched->CreateTask([record] { record(2); }, "second"));
    for (auto name : {"peer_a", "peer_b"}) {
        CHECK(sched->CreateTask([state] {
            ++state->peers;
            if (!Wait([&] { return state->release.load(); })) state->timeout = true;
        }, name));
    }
    CHECK(Wait([&] { return state->peers == 2; }, 1s));
    CHECK(state->order == 0);
    state->release = true;
    // Higher priority first, FIFO within that priority, including requeue.
    CHECK(Wait([&] { return state->order == 1234; }));
    CHECK(!state->timeout);
    return true;
}

bool Run(Scheduler* sched) {
    CHECK(ProcessorSnapshots());
    CHECK(NotifyBeforeYield(sched, RoutineState::DATA_WAIT, 1));
    CHECK(NotifyBeforeYield(sched, RoutineState::IO_WAIT, 1024));
    CHECK(NotifyBeforeYield(sched, RoutineState::DATA_WAIT, 1, false));
    CHECK(WakeSeveralWorkers(sched));
    CHECK(AsyncHandoff());
    CHECK(DispatchSuspended(sched));
    CHECK(StaleVisitor(sched));
    CHECK(TimersAndRemoval(sched));
    return true;
}
}  // namespace

int main(int argc, char** argv) {
    alarm(15);
    if (!hnu::cmw::Init("cmw_classic_scheduler_test")) return 1;
    const std::string mode = argc == 2 ? argv[1] : "";
    if (mode == "--groups") GlobalData::Instance()->SetProcessGroup("classic_test");
    if (mode == "--fallback") GlobalData::Instance()->SetProcessGroup("fallback_test");
    auto* sched = hnu::cmw::scheduler::Instance();
    std::atomic<bool> inspecting{true};
    std::thread observer;
    if (sched && mode.empty()) {
        observer = std::thread([&] {
            while (inspecting.load()) {
                sched->CheckSchedStatus();
                std::this_thread::sleep_for(5ms);
            }
        });
    }
    const bool ok = sched && (mode == "--idle" ||
        (mode == "--groups" ? GroupsAndPriorities(sched) : Run(sched)));
    std::this_thread::sleep_for(10ms);
    const auto start = Clock::now();
    hnu::cmw::Clear();
    inspecting = false;
    if (observer.joinable()) observer.join();
    alarm(0);
    if (Clock::now() - start >= 2s) {
        std::cerr << "Classic scheduler shutdown took at least 2 seconds\n";
        return 1;
    }
    return ok ? 0 : 1;
}
