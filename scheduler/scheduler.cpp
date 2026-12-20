
#include <utility>

#include <cmw/scheduler/scheduler.h>
#include <cmw/common/environment.h>
#include <cmw/common/file.h>
#include <cmw/common/global_data.h>
#include <cmw/common/util.h>
#include <cmw/data/data_visitor.h>
#include <cmw/scheduler/processor_context.h>
#include <cmw/scheduler/processor.h>
#include <cmw/scheduler/processor_context.h>

namespace hnu    {
namespace cmw   {
namespace scheduler {

using hnu::cmw::common::GlobalData;

bool Scheduler::CreateTask(const RoutineFactory& factory,
                           const std::string& name){
    return CreateTask(factory.create_routine(), name, factory.GetDataVisitor());
}

bool Scheduler::CreateTask(std::function<void()>&& func,
                           const std::string& name,
                           std::shared_ptr<DataVisitorBase> visitor){
    if(cyber_likely(stop_.load())){
        ADEBUG << "scheduler is stoped, cannot create task!";
        return false;
    }

    auto task_id = GlobalData::RegisterTaskName(name);

    //新建一个croutine
    auto cr = std::make_shared<CRoutine>(func);
    cr->set_id(task_id);
    cr->set_name(name);

    AINFO << "create croutine: " << name;

    if(!DispatchTask(cr)){
        return false;
    }
    if(visitor != nullptr){
        // A delayed notification belongs to this registration, even if a
        // new subscription has since reused the same task name and id.
        std::weak_ptr<CRoutine> target = cr;
        visitor->RegisterNotifyCallback([this, target]() {
            if (stop_.load()) return;
            if (auto routine = target.lock()) NotifyRoutine(routine);
        });
    }

    return true;
}

bool Scheduler::NotifyTask(uint64_t crid){
    if(cyber_likely(stop_.load())){
        return true;
    }
    return NotifyProcessor(crid);
}

void Scheduler::ProcessLevelResourceControl() {
  std::vector<int> cpus;
  if (ParseCpuset(process_level_cpuset_, &cpus)) SetCurrentThreadAffinity(cpus);
}

void Scheduler::SetInnerThreadAttr(const std::string& name, std::thread* thr, pid_t tid) {
  const auto it = inner_thr_confs_.find(name);
  if (!thr || it == inner_thr_confs_.end()) return;
  const auto& config = it->second;
  std::vector<int> cpus;
  if (ParseCpuset(config.cpuset, &cpus)) SetSchedAffinity(thr, cpus, "range");
  SetSchedPolicy(thr, config.policy, config.prio, tid);
}

void Scheduler::Shutdown() {
  if(cyber_likely(stop_.exchange(true))){
    return;
  }

  for(auto& ctx : pctxs_){
    ctx->Shutdown();
  }

  std::vector<uint64_t> cr_list;
  {
    ReadLockGuard<AtomicRWLock> lk(id_cr_lock_);
    for(auto& cr : id_cr_){
      cr_list.emplace_back(cr.second->id());
    }
  }

  for(auto& id : cr_list){
    RemoveCRoutine(id);
  }

  std::vector<std::shared_ptr<Processor>> processors;
  {
    std::lock_guard<std::mutex> lock(processors_mutex_);
    processors.swap(processors_);
  }
  for(auto& processor : processors){
    processor->Stop();
  }

  pctxs_.clear();
}

void Scheduler::CheckSchedStatus(){
  std::vector<std::shared_ptr<Processor>> processors;
  {
    std::lock_guard<std::mutex> lock(processors_mutex_);
    if (stop_.load()) return;
    processors = processors_;
  }
  std::string snap_info;
  auto now = Time::Now().ToNanosecond();
  for (const auto& processor : processors) {
    auto snap = processor->ProcSnapshot();
    const auto start = snap->execute_start_time.load();
    if (start) {
      // A worker may have switched to a new routine since the scan began.
      const auto execute_time = now > start ? (now - start) / 1000000 : 0;
      snap_info.append(std::to_string(snap->processor_id.load()))
          .append(":")
          .append(snap->routine_name)
          .append(":")
          .append(std::to_string(execute_time));
    } else {
      snap_info.append(std::to_string(snap->processor_id.load()))
          .append(":idle");
    }
    snap_info.append(", ");
  }
  snap_info.append("timestamp: ").append(std::to_string(now));
  AINFO << snap_info;
  snap_info.clear();
}

}
}
}
