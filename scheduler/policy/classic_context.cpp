#include <cmw/scheduler/policy/classic_context.h>

#include <algorithm>
#include <unordered_map>

namespace hnu {
namespace cmw {
namespace scheduler {

using croutine::RoutineState;

namespace {
// Removal can cross worker groups. Each blocked coroutine has one outgoing
// edge. Its worker and the remover's shared_ptr keep both endpoints alive.
std::mutex removal_mutex;
std::unordered_map<const CRoutine*, const CRoutine*> waiting_for;

bool BeginRemovalWait(const CRoutine* caller, const CRoutine* target) {
    std::lock_guard<std::mutex> lock(removal_mutex);
    for (auto* next = target; next != caller; ) {
        auto it = waiting_for.find(next);
        if (it == waiting_for.end()) {
            waiting_for.emplace(caller, target);
            return true;
        }
        next = it->second;
    }
    return false;
}
}  // namespace

bool ClassicContext::Idle() {
    std::lock_guard<std::mutex> lock(mutex_);
    return !running_ && !ready_mask_ &&
           (timers_.empty() || timers_.begin()->first > Clock::now());
}

void ClassicContext::MakeReady(const Routine& cr) {
    cr->set_state(RoutineState::READY);
    phases_.at(cr.get()) = Phase::READY;
    ready_[cr->priority()].push_back(cr);
    ready_mask_ |= 1u << cr->priority();
}

void ClassicContext::Add(const Routine& cr) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        phases_.emplace(cr.get(), Phase::WAITING);
        Schedule(cr);
    }
    work_.notify_one();
}

void ClassicContext::Notify(const Routine& cr, bool interrupt_sleep) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = phases_.find(cr.get());
        if (it == phases_.end() || stop_) return;
        switch (it->second) {
            case Phase::RUNNING:
                // A producer can arrive between checking an empty queue and
                // Yield(DATA_WAIT). Consume one latched update in OnYield.
                cr->SetUpdateFlag();
                if (interrupt_sleep && cr->state() == RoutineState::SLEEP) {
                    cr->set_state(RoutineState::READY);
                }
                return;
            case Phase::SLEEPING:
                if (!interrupt_sleep) return;
                CancelTimer(cr);
                break;
            case Phase::WAITING:
                if (cr->state() == RoutineState::FINISHED) return;
                break;
            case Phase::READY:
            case Phase::REMOVING:
                return;
        }
        MakeReady(cr);
    }
    work_.notify_one();
}

void ClassicContext::CancelTimer(const Routine& cr) {
    const auto range = timers_.equal_range(cr->wake_time());
    for (auto it = range.first; it != range.second; ++it) {
        if (it->second == cr) {
            timers_.erase(it);
            break;
        }
    }
}

void ClassicContext::ExpireTimers() {
    if (timers_.empty()) return;
    const auto now = Clock::now();
    while (!timers_.empty() && timers_.begin()->first <= now) {
        MakeReady(timers_.begin()->second);
        timers_.erase(timers_.begin());
    }
}

ClassicContext::Routine ClassicContext::NextRoutine() {
    std::unique_lock<std::mutex> lock(mutex_);
    if (stop_) return nullptr;
    ExpireTimers();
    if (!ready_mask_) return nullptr;

    const auto priority = 31u - __builtin_clz(ready_mask_);
    auto& queue = ready_[priority];
    auto cr = std::move(queue.front());
    queue.pop_front();
    if (queue.empty()) ready_mask_ &= ~(1u << priority);
    phases_.at(cr.get()) = Phase::RUNNING;
    running_ = true;
    return cr;
}

void ClassicContext::OnYield(const Routine& cr) {
    std::unique_lock<std::mutex> lock(mutex_);
    running_ = false;
    if (phases_.at(cr.get()) == Phase::REMOVING) {
        phases_.erase(cr.get());
        cr->Release();
        lock.unlock();
        retired_.notify_all();
        return;
    }
    Schedule(cr);
}

void ClassicContext::Schedule(const Routine& cr) {
    switch (cr->UpdateState()) {
        case RoutineState::READY:
            MakeReady(cr);
            break;
        case RoutineState::SLEEP:
            phases_.at(cr.get()) = Phase::SLEEPING;
            timers_.emplace(cr->wake_time(), cr);
            break;
        default:
            phases_.at(cr.get()) = Phase::WAITING;
    }
}

void ClassicContext::Wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!stop_ && !ready_mask_) {
        if (timers_.empty()) {
            work_.wait(lock);
        } else {
            const auto deadline = timers_.begin()->first;
            work_.wait_until(lock, deadline);
        }
        ExpireTimers();
    }
}

bool ClassicContext::RemoveCRoutine(const Routine& cr) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto it = phases_.find(cr.get());
    if (it == phases_.end()) return false;
    const bool first = it->second != Phase::REMOVING;
    cr->Stop();
    if (it->second == Phase::RUNNING || it->second == Phase::REMOVING) {
        it->second = Phase::REMOVING;
        // A self-removal or the last edge of a cycle must return so the
        // caller can yield. OnYield still retires the stopped target.
        const auto* caller = CRoutine::GetCurrentRoutine();
        if (caller && !BeginRemovalWait(caller, cr.get())) return first;
        retired_.wait(lock, [&] { return !phases_.count(cr.get()); });
        if (caller) {
            std::lock_guard<std::mutex> guard(removal_mutex);
            waiting_for.erase(caller);
        }
        return first;
    }
    if (it->second == Phase::READY) {
        auto& queue = ready_[cr->priority()];
        queue.erase(std::find(queue.begin(), queue.end(), cr));
        if (queue.empty()) ready_mask_ &= ~(1u << cr->priority());
    } else if (it->second == Phase::SLEEPING) {
        CancelTimer(cr);
    }
    phases_.erase(it);
    cr->Release();
    return true;
}

void ClassicContext::Shutdown() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_ = true;
    }
    work_.notify_all();
}

}  // namespace scheduler
}  // namespace cmw
}  // namespace hnu
