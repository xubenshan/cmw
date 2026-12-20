#ifndef CMW_SCHEDULER_COMMON_PIN_THREAD_H_
#define CMW_SCHEDULER_COMMON_PIN_THREAD_H_

#include <sys/types.h>

#include <string>
#include <thread>
#include <vector>

namespace hnu {
namespace cmw {
namespace scheduler {

// Empty settings inherit the thread defaults. Invalid input fails without
// publishing a partial list of CPUs.
bool ParseCpuset(const std::string& str, std::vector<int>* cpuset);
bool SetCurrentThreadAffinity(const std::vector<int>& cpus);
bool SetSchedAffinity(std::thread* thread, const std::vector<int>& cpus,
                      const std::string& affinity, int cpu_id = -1);

// For SCHED_OTHER a supplied Linux thread ID permits setting the nice value.
// Without a TID only the scheduling policy (priority zero) can be selected.
bool SetSchedPolicy(std::thread* thread, const std::string& policy,
                    int priority, pid_t tid = -1);

}  // namespace scheduler
}  // namespace cmw
}  // namespace hnu

#endif
