#ifndef CMW_SCHEDULER_POLICY_PROCESSOR_CONTEXT_H_
#define CMW_SCHEDULER_POLICY_PROCESSOR_CONTEXT_H_

#include <limits>
#include <memory>
#include <mutex>

#include <cmw/base/macros.h>
#include <cmw/croutine/croutine.h>

namespace hnu    {
namespace cmw   {
namespace scheduler {

using croutine::CRoutine;

class ProcessorContext {
 public:
  virtual ~ProcessorContext() = default;
  virtual void Shutdown();
  bool Stopped() const { return stop_.load(); }
  virtual void OnYield(const std::shared_ptr<CRoutine>& cr) { cr->Release(); }
  virtual std::shared_ptr<CRoutine> NextRoutine() = 0;
  virtual void Wait() = 0;

 protected:
  std::atomic<bool> stop_{false};
};

}
}
}

#endif