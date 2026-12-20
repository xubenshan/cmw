#include <cmw/common/environment.h>
#include <cmw/common/file.h>
#include <cmw/scheduler/policy/classic_context.h>
#include <cmw/scheduler/processor.h>
#include <cmw/scheduler/policy/scheduler_classic.h>
#include <cmw/config/cmw_conf.h>
#include <cmw/config/conf_parse.h>

namespace hnu    {
namespace cmw   {
namespace scheduler {

using hnu::cmw::base::ReadLockGuard;
using hnu::cmw::base::WriteLockGuard;
using hnu::cmw::common::GetAbsolutePath;
using hnu::cmw::config::GetCmwConfFromFile;
using hnu::cmw::common::GlobalData;
using hnu::cmw::common::PathExists;
using hnu::cmw::common::WorkRoot;
using hnu::cmw::croutine::RoutineState;


SchedulerClassic::SchedulerClassic(){

    std::string conf("conf/");
    conf.append(GlobalData::Instance()->ProcessGroup()).append(".conf");

    // cfg_file = CMW_PATH/conf/***.conf 
    auto cfg_file = GetAbsolutePath(WorkRoot(), conf);

    hnu::cmw::config::CmwConfig cfg;

    if(PathExists(cfg_file) && GetCmwConfFromFile(cfg_file, &cfg)){
        for(auto& thr : cfg.scheduler_conf.threads){
            inner_thr_confs_[thr.name] = thr;
        }
        
        if(!cfg.scheduler_conf.process_level_cpuset.empty()){
            process_level_cpuset_ = cfg.scheduler_conf.process_level_cpuset;
            AINFO << "scheduler_conf.process_level_cpuset: " << cfg.scheduler_conf.process_level_cpuset;
            ProcessLevelResourceControl();
        }

        classic_conf_ = cfg.scheduler_conf.classic_conf;
        for(auto& group : classic_conf_.groups){
            auto group_name = group.name;
            for(auto task : group.tasks){
                task.group_name = group_name;
                cr_confs_[task.name] = task;
                AINFO << "cr_confs_[" << task.name <<"]";
            }
        }
    } else {
        // if do not set default_proc_num in scheduler conf
        // give a default value
        uint32_t proc_num = 2;
        auto& global_conf = GlobalData::Instance()->Config();
        if(global_conf.scheduler_conf.default_proc_num){
            proc_num = global_conf.scheduler_conf.default_proc_num;
        }

        task_pool_size_ = proc_num;

        classic_conf_.groups.emplace_back();

        auto& sched_group = classic_conf_.groups.back();

        sched_group.name = DEFAULT_GROUP_NAME;
        sched_group.processor_num = proc_num;
    }

    CreateProcessor();
}
/**
scheduler_conf {
  policy: "classic"
  classic_conf {
    groups: [
      {
        name: "control"
        processor_num: 8
        affinity: "range"
        cpuset: "8-15"
        processor_policy: "SCHED_OTHER"
        processor_prio: 0
        tasks: [
          {
            name: "control_/apollo/planning"
            prio: 10
          },
          {
            name: "canbus_/apollo/control"
            prio: 11
          }
        ]
      }
    ]
  }
}
 */
void SchedulerClassic::CreateProcessor(){
    for(auto& group : classic_conf_.groups){
        auto& group_name = group.name;

        auto proc_num = group.processor_num;
        if(task_pool_size_ == 0){
            task_pool_size_ = proc_num;
        }

        auto& affinity = group.affinity;
        auto& processor_policy = group.processor_policy;
        auto processor_prio = group.processor_prio;

        std::vector<int> cpuset;

        ParseCpuset(group.cpuset, &cpuset);
        // 根据proc_num数量创建Processor
        for(uint32_t i=0; i<proc_num; i++){
            auto ctx = std::make_shared<ClassicContext>(group_name);
            pctxs_.emplace_back(ctx);

            auto proc = std::make_shared<Processor>();
            proc->BindContext(ctx);

            SetSchedAffinity(proc->Thread(), cpuset, affinity, i);
            SetSchedPolicy(proc->Thread(), processor_policy, processor_prio,
                     proc->Tid());
            processors_.emplace_back(proc);
        }
    }
}

bool SchedulerClassic::DispatchTask(const std::shared_ptr<CRoutine>& cr){
    if (classic_conf_.groups.empty()) {
        return false;
    }
    const auto task = cr_confs_.find(cr->name());
    const auto& group = task == cr_confs_.end()
                            ? classic_conf_.groups.front().name
                            : task->second.group_name;
    const auto locks = ClassicContext::rq_locks_.find(group);
    if (locks == ClassicContext::rq_locks_.end()) {
        AERROR << "No processor for scheduler group " << group;
        return false;
    }
    auto priority = task == cr_confs_.end() ? cr->priority() : task->second.prio;
    if (priority >= MAX_PRIO) {
        AWARN << cr->name() << " priority exceeds " << MAX_PRIO - 1;
        priority = MAX_PRIO - 1;
    }

    // Publish the configured task and its queue entry together. Removal
    // cannot observe the task before it has been added to the ready queue.
    {
        WriteLockGuard<AtomicRWLock> tasks(id_cr_lock_);
        if (stop_.load() || id_cr_.find(cr->id()) != id_cr_.end()) {
            return false;
        }
        cr->set_group_name(group);
        cr->set_priority(priority);
        WriteLockGuard<AtomicRWLock> queue(locks->second.at(priority));
        id_cr_.emplace(cr->id(), cr);
        ClassicContext::cr_group_.at(group).at(priority).emplace_back(cr);
    }
    // 唤醒协程所属的group内的processor执行任务
    ClassicContext::Notify(group);
    return true;
}

bool SchedulerClassic::NotifyProcessor(uint64_t crid) {
    if(cyber_likely(stop_)){
        return true;
    }

    {
        ReadLockGuard<AtomicRWLock> lk(id_cr_lock_);
        if(id_cr_.find(crid) != id_cr_.end()){
            auto cr = id_cr_[crid];
            if(cr->state() == RoutineState::DATA_WAIT || 
               cr->state() == RoutineState::IO_WAIT ){
               cr->SetUpdateFlag();
            }

            ClassicContext::Notify(cr->group_name());
            return true;
        }
    }
    return false;
}

bool SchedulerClassic::RemoveTask(const std::string& name) {
    return RemoveCRoutine(GlobalData::GenerateHashId(name)) || stop_.load();
}

bool SchedulerClassic::RemoveCRoutine(uint64_t crid){
    std::shared_ptr<CRoutine> cr;
    {
        ReadLockGuard<AtomicRWLock> lk(id_cr_lock_);
        auto it = id_cr_.find(crid);
        if (it == id_cr_.end()) {
            return false;
        }
        cr = it->second;
    }

    // Reserve the name while waiting so concurrent removers can also wait
    // for the in-flight callback. Only the caller that unlinked it may erase
    // the entry. Its local shared_ptr keeps destruction outside the lock.
    if (!ClassicContext::RemoveCRoutine(cr)) {
        return false;
    }

    WriteLockGuard<AtomicRWLock> lk(id_cr_lock_);
    id_cr_.erase(crid);
    return true;
}

}
}
}
