#ifndef CMW_SCHEDULER_POLICY_CLASSIC_CONTEXT_H_
#define CMW_SCHEDULER_POLICY_CLASSIC_CONTEXT_H_

#include <array>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <unordered_map>

#include <cmw/scheduler/processor_context.h>

namespace hnu {
namespace cmw {
namespace scheduler {

constexpr uint32_t MAX_PRIO = 20;
static_assert(MAX_PRIO <= 32, "ready priorities must fit the bit mask");
constexpr char DEFAULT_GROUP_NAME[] = "default_grp";

// A single Classic worker consumes this context. Other threads may enqueue,
// notify or remove tasks. User code always runs outside the context lock.
class ClassicContext : public ProcessorContext {
 public:
    using Routine = std::shared_ptr<CRoutine>;

    bool Idle();
    void Add(const Routine& cr);
    void Notify(const Routine& cr, bool interrupt_sleep = false);
    bool RemoveCRoutine(const Routine& cr);

    Routine NextRoutine() override;
    void OnYield(const Routine& cr) override;
    void Wait() override;
    void Shutdown() override;

 private:
    using Clock = std::chrono::steady_clock;
    enum class Phase { READY, RUNNING, WAITING, SLEEPING, REMOVING };

    // Caller holds mutex_. The routine's address identifies one generation,
    // including during self-removal followed by reuse of the same task name.
    void Schedule(const Routine& cr);
    void MakeReady(const Routine& cr);
    void CancelTimer(const Routine& cr);
    void ExpireTimers();

    std::mutex mutex_;
    std::condition_variable work_;
    std::condition_variable retired_;
    std::unordered_map<CRoutine*, Phase> phases_;
    std::array<std::deque<Routine>, MAX_PRIO> ready_;
    uint32_t ready_mask_ = 0;
    std::multimap<Clock::time_point, Routine> timers_;
    bool running_ = false;
};

}  // namespace scheduler
}  // namespace cmw
}  // namespace hnu

#endif
