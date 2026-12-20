#ifndef CMW_SCHEDULER_POLICY_SCHEDULER_CLASSIC_H_
#define CMW_SCHEDULER_POLICY_SCHEDULER_CLASSIC_H_


#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include <cmw/croutine/croutine.h>
#include <cmw/scheduler/scheduler.h>
#include <cmw/config/classic_conf.h>

namespace hnu    {
namespace cmw   {
namespace scheduler {

using hnu::cmw::croutine::CRoutine;
using hnu::cmw::config::ClassicConf;
using hnu::cmw::config::ClassicTask;

class ClassicContext;

class SchedulerClassic : public Scheduler {

public:
    bool RemoveCRoutine(uint64_t crid) override;
    bool RemoveTask(const std::string& name) override;
    bool DispatchTask(const std::shared_ptr<CRoutine>&) override;
private:
    friend Scheduler* Instance();
    SchedulerClassic();
    void CreateProcessor();
    bool NotifyProcessor(uint64_t crid) override;
    void NotifyRoutine(const std::shared_ptr<CRoutine>& cr) override;
    std::unordered_map<std::string, ClassicTask> cr_confs_;

    ClassicConf classic_conf_;
    struct Group {
        // Only DispatchTask advances next, under id_cr_lock_. The vector is
        // populated at startup and never resized after scheduler publication.
        std::vector<std::shared_ptr<ClassicContext>> workers;
        size_t next = 0;

        size_t SelectWorker();
    };
    std::unordered_map<std::string, Group> groups_;
};


}
}
}
#endif