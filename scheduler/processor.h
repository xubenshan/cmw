#ifndef CMW_SCHEDULER_PROCESSOR_H_
#define CMW_SCHEDULER_PROCESSOR_H_

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <cmw/config/scheduler_conf.h>
#include <cmw/croutine/croutine.h>
#include <cmw/scheduler/processor_context.h>

namespace hnu    {
namespace cmw   {
namespace scheduler {

using croutine::CRoutine;

struct Snapshot {
  std::atomic<uint64_t> execute_start_time = {0};
  std::atomic<pid_t> processor_id = {0};
  std::string routine_name;
};

class Processor {

public:
    Processor();
    virtual ~Processor();

    void Run();
    void Stop();
    void BindContext(const std::shared_ptr<ProcessorContext>& context);
    std::thread* Thread() { return &thread_; }

    std::atomic<pid_t>& Tid();
    // Each call returns a point-in-time copy, including the routine name.
    std::shared_ptr<Snapshot> ProcSnapshot();
    
private:
    std::shared_ptr<ProcessorContext> context_;

    std::condition_variable cv_ctx_;
    std::once_flag thread_flag_;
    std::mutex mtx_ctx_;
    std::thread thread_;

    std::atomic<pid_t> tid_{-1};
    std::atomic<bool> running_{false};

    std::mutex snapshot_mutex_;
    std::string routine_name_;
    std::atomic<uint64_t> execute_start_time_{0};
};
}
}
}

#endif
