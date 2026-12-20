#include <cmw/scheduler/policy/classic_context.h>

#include <algorithm>

namespace hnu {
namespace cmw {
namespace scheduler {

using croutine::RoutineState;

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

    // A long callback must not strand another ready task or an unarmed timer.
    const bool handoff = ready_mask_ || (!timers_.empty() && timers_.begin()->first < armed_);
    lock.unlock();
    if (handoff) work_.notify_one();
    return cr;
}

void ClassicContext::OnYield(const Routine& cr) {
    std::unique_lock<std::mutex> lock(mutex_);
    if (phases_.at(cr.get()) == Phase::REMOVING) {
        phases_.erase(cr.get());
        cr->Release();
        lock.unlock();
        retired_.notify_all();
        return;
    }
    // The current worker goes straight back to NextRoutine. If it takes
    // another job, NextRoutine hands off any remaining work to a peer.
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
        if (timers_.empty() || timers_.begin()->first >= armed_) {
            work_.wait(lock);
        } else {
            // Only one worker needs the earliest deadline. A newly inserted
            // earlier timer can be covered by another worker immediately.
            const auto deadline = timers_.begin()->first;
            armed_ = deadline;
            work_.wait_until(lock, deadline);
            if (armed_ == deadline) armed_ = Clock::time_point::max();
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
        if (CRoutine::GetCurrentRoutine() != cr.get()) {
            retired_.wait(lock, [&] { return !phases_.count(cr.get()); });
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
