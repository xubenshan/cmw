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
    }

    if (classic_conf_.groups.empty()) {
        classic_conf_.groups.emplace_back();
        classic_conf_.groups.back().name = DEFAULT_GROUP_NAME;
    }
    const auto configured = GlobalData::Instance()->Config().scheduler_conf.default_proc_num;
    for (auto& group : classic_conf_.groups) {
        if (!group.processor_num) group.processor_num = configured ? configured : 2;
    }
    CreateProcessor();
}

size_t SchedulerClassic::Group::SelectWorker() {
    // Start at the next worker on each dispatch. In particular, long-lived
    // subscriptions and Async workers should not all start on the same thread.
    size_t target = next;
    for (size_t i = 0; i < workers.size(); ++i) {
        const auto candidate = (next + i) % workers.size();
        if (workers[candidate]->Idle()) {
            target = candidate;
            break;
        }
    }
    next = (target + 1) % workers.size();
    return target;
}

void SchedulerClassic::CreateProcessor(){
    for(auto& group : classic_conf_.groups){
        auto& workers = groups_[group.name].workers;
        auto proc_num = group.processor_num;
        if(task_pool_size_ == 0){
            task_pool_size_ = proc_num;
        }

        auto& affinity = group.affinity;
        auto& processor_policy = group.processor_policy;
        auto processor_prio = group.processor_prio;

        std::vector<int> cpuset;

        bool pin = ParseCpuset(group.cpuset, &cpuset);
        if (pin && affinity == "1to1" && cpuset.size() < proc_num) {
            AWARN << "Group " << group.name << " needs one CPU per worker in 1to1 mode"
                  << ", keeping inherited affinity";
            pin = false;
        }
        // 根据proc_num数量创建Processor
        for(uint32_t i=0; i<proc_num; i++){
            // Each worker owns its ready queues and timers. A suspended C++
            // stack may contain cached addresses of thread-local objects.
            auto ctx = std::make_shared<ClassicContext>();
            workers.push_back(ctx);
            pctxs_.push_back(ctx);
            auto proc = std::make_shared<Processor>();
            proc->BindContext(ctx);

            if (pin) SetSchedAffinity(proc->Thread(), cpuset, affinity, i);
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
    auto context = groups_.find(group);
    if (context == groups_.end() || context->second.workers.empty()) {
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
        // Reserve the coroutine until it has been detached. Thread affinity
        // starts at dispatch. A caller handing over a manually suspended stack
        // must ensure that it is safe to transfer to a scheduler thread.
        if (cr->stopped() || cr->state() == croutine::RoutineState::FINISHED ||
            !cr->Acquire()) {
            return false;
        }
        cr->set_group_name(group);
        cr->set_priority(priority);
        const auto slot = context->second.SelectWorker();
        cr->set_processor_id(static_cast<int>(slot));
        const auto& owner = context->second.workers[slot];
        std::weak_ptr<ClassicContext> weak_owner = owner;
        std::weak_ptr<CRoutine> weak_cr = cr;
        cr->SetWakeCallback([weak_owner, weak_cr] {
            auto ctx = weak_owner.lock();
            auto routine = weak_cr.lock();
            if (ctx && routine) ctx->Notify(routine, true);
        });
        id_cr_.emplace(cr->id(), cr);
        owner->Add(cr);
    }
    return true;
}

bool SchedulerClassic::NotifyProcessor(uint64_t crid) {
    if (stop_.load()) return true;
    ReadLockGuard<AtomicRWLock> lock(id_cr_lock_);
    const auto it = id_cr_.find(crid);
    if (it == id_cr_.end()) return false;
    NotifyRoutine(it->second);
    return true;
}

void SchedulerClassic::NotifyRoutine(const std::shared_ptr<CRoutine>& cr) {
    groups_.at(cr->group_name()).workers.at(cr->processor_id())->Notify(cr);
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
    if (!groups_.at(cr->group_name()).workers.at(cr->processor_id())->RemoveCRoutine(cr)) {
        return false;
    }

    WriteLockGuard<AtomicRWLock> lk(id_cr_lock_);
    id_cr_.erase(crid);
    return true;
}

}
}
}
