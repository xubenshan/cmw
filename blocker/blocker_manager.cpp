#include <cmw/blocker/blocker_manager.h>


namespace hnu {
namespace cmw {
namespace blocker {

BlockerManager::BlockerManager() {}

BlockerManager::~BlockerManager() { blockers_.clear(); }


void BlockerManager::Observe() {
  std::lock_guard<std::mutex> lock(blocker_mutex_);
  for (auto& item : blockers_) {
    item.second->Observe();
  }
}

void BlockerManager::Reset() {
  BlockerMap retired;
  {
    std::lock_guard<std::mutex> lock(blocker_mutex_);
    retired.swap(blockers_);
  }
  // Destroying a callback capture can call back into the manager.
  for (auto& item : retired) item.second->Reset();
}


}
}
}