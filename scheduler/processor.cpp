#include <cmw/scheduler/processor.h>

#include <sched.h>
#include <sys/resource.h>
#include <sys/syscall.h>

#include <chrono>

#include <cmw/common/global_data.h>
#include <cmw/common/log.h>
#include <cmw/croutine/croutine.h>
#include <cmw/time/time.h>

namespace hnu    {
namespace cmw   {
namespace scheduler {

using hnu::cmw::common::GlobalData;


Processor::Processor() { running_.store(true); }

Processor::~Processor() { Stop(); }

std::shared_ptr<Snapshot> Processor::ProcSnapshot() {
    auto snap = std::make_shared<Snapshot>();
    std::lock_guard<std::mutex> lock(snapshot_mutex_);
    snap->processor_id = tid_.load();
    const auto start = execute_start_time_.load(std::memory_order_relaxed);
    if (start) {
        snap->execute_start_time = start;
        snap->routine_name = routine_name_;
    }
    return snap;
}

void Processor::Run(){
    tid_.store(static_cast<int>(syscall(SYS_gettid)));

    while (cyber_likely(running_.load()))
    {
        if(cyber_likely(context_ != nullptr)){
            auto croutine = context_->NextRoutine();
            if(croutine){
                {
                    std::lock_guard<std::mutex> lock(snapshot_mutex_);
                    routine_name_ = croutine->name();
                    execute_start_time_.store(Time::Now().ToNanosecond(), std::memory_order_relaxed);
                }
                croutine->Resume();
                // Going idle only changes the timestamp. The next name change
                // takes the lock, so a reader can finish copying this name.
                execute_start_time_.store(0, std::memory_order_relaxed);
                context_->OnYield(croutine);
            }else {
                if (context_->Stopped()) break;
                context_->Wait();
            }
        }else{
            std::unique_lock<std::mutex> lk(mtx_ctx_);
            cv_ctx_.wait_for(lk, std::chrono::milliseconds(10));
        }
    }
    
}

void Processor::Stop(){
    if(!running_.exchange(false)){
        return;
    }

    if(context_){
        context_->Shutdown();
    }

    cv_ctx_.notify_one();
    if(thread_.joinable()){
        thread_.join();
    }
}

void Processor::BindContext(const std::shared_ptr<ProcessorContext>& context){
    context_ = context;
    std::call_once(thread_flag_,
                   [this](){ thread_ = std::thread(&Processor::Run, this); });
}

std::atomic<pid_t>& Processor::Tid() {
  while (tid_.load() == -1) {
    cpu_relax();
  }
  return tid_;
}


}
}
}
