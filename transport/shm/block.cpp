#include <cmw/transport/shm/block.h>

namespace hnu{
namespace cmw{
namespace transport{

const int32_t Block::kRWLockFree = 0;
const int32_t Block::kWriteExclusive = -1; //代表正在写
const int32_t Block::kMaxTryLockTimes = 5;

Block::Block() : msg_size_(0) , msg_info_size_(0) {}

Block::~Block() {}

//对block加上写锁
bool Block::TryLockForWrite(){
    int32_t rw_lock_free = kRWLockFree;
    return lock_num_.compare_exchange_strong(rw_lock_free, kWriteExclusive,
                                             std::memory_order_acq_rel,
                                             std::memory_order_relaxed);
}

//加block加上读锁
bool Block::TryLockForRead() {
    int32_t count = lock_num_.load(std::memory_order_relaxed);
    for (int i = 0; i < kMaxTryLockTimes && count >= kRWLockFree; ++i) {
        if (lock_num_.compare_exchange_weak(count, count + 1,
                                           std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}

//释放读锁,将lock_num_-1
void Block::ReleaseReadLock() { lock_num_.fetch_sub(1); }

//释放写锁,将lock_num_+1
void Block::ReleaseWriteLock() { lock_num_.fetch_add(1); }


}
}
}
