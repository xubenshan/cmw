#include <cmw/transport/shm/condition_notifier.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <string.h>
#include <chrono>
#include <thread>
#include <cmw/common/util.h>
#include <cmw/common/log.h>
namespace hnu{
namespace cmw{
namespace transport{

using common::Hash;

ConditionNotifier::ConditionNotifier(){
    key_ = static_cast<key_t>(Hash("/hnu/cmw/transport/shm/notifier"));
    shm_size_ = sizeof(Indicator);

    if(!Init()){
        AERROR << "fail to init condition notifier." ;
        is_shutdown_.store(true);
        return;
    }

    // Sequence zero denotes an unpublished notification slot.
    uint64_t initial = 0;
    indicator_->next_seq.compare_exchange_strong(initial, 1);
    next_seq_ = indicator_->next_seq.load();
}

ConditionNotifier::~ConditionNotifier() {Shutdown();}

void ConditionNotifier::Shutdown( ){
    if(is_shutdown_.exchange(true)){
        return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    Reset();
}


bool ConditionNotifier::Notify(const ReadableInfo& info) {
    if (is_shutdown_.load()) {
        return false;
    }
    const auto seq = indicator_->next_seq.fetch_add(1);
    const auto index = seq % kBufLength;
    auto& slot = indicator_->infos[index];
    auto* published = &indicator_->seqs[index];
    // Preserve the existing shared-memory layout. The head reserves a slot,
    // while the per-slot sequence commits a complete notification.
    __atomic_store_n(published, 0, __ATOMIC_RELEASE);
    __atomic_store_n(&slot.host_id_, info.host_id_, __ATOMIC_RELEASE);
    __atomic_store_n(&slot.channel_id_, info.channel_id_, __ATOMIC_RELEASE);
    __atomic_store_n(&slot.block_index_, info.block_index_, __ATOMIC_RELEASE);
    __atomic_store_n(published, seq, __ATOMIC_RELEASE);
    return true;
}

bool ConditionNotifier::Listen(int timeout_ms, ReadableInfo* info) {
    RETURN_VAL_IF_NULL(info, false);
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (!is_shutdown_.load()) {
        const auto head = indicator_->next_seq.load();
        if (head > next_seq_) {
            // After a ring overrun, start at the oldest retained slot.
            if (head - next_seq_ > kBufLength) {
                next_seq_ = head - kBufLength;
            }
            const auto index = next_seq_ % kBufLength;
            const auto* published = &indicator_->seqs[index];
            if (__atomic_load_n(published, __ATOMIC_ACQUIRE) == next_seq_) {
                const auto& slot = indicator_->infos[index];
                info->host_id_ = __atomic_load_n(&slot.host_id_, __ATOMIC_ACQUIRE);
                info->channel_id_ = __atomic_load_n(&slot.channel_id_, __ATOMIC_ACQUIRE);
                info->block_index_ = __atomic_load_n(&slot.block_index_, __ATOMIC_ACQUIRE);
                // A concurrent wrap must not expose a mix of two entries.
                if (__atomic_load_n(published, __ATOMIC_ACQUIRE) == next_seq_) {
                    ++next_seq_;
                    return true;
                }
            }
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
    return false;
}

bool ConditionNotifier::Init() { return OpenOrCreate(); }


bool ConditionNotifier::OpenOrCreate(){
    int retry = 0;
    int shmid = 0;
    while (retry < 2)
    {
        shmid = shmget(key_, shm_size_, 0644 | IPC_CREAT | IPC_EXCL);
        if(shmid != -1){
            break;
        }

        if(EINVAL == errno){
            AINFO << "need larger space, recreate.";
            Reset();
            Remove();
            ++retry;
        } else if( EEXIST == errno){
            ADEBUG << "shm already exist, open only.";
            return OpenOnly();
        } else {
            break;
        }
    }

    if(shmid == -1){
            AERROR << "create shm failed, error code: " << strerror(errno);
            return false;
    }

    managed_shm_ = shmat(shmid, nullptr ,0);

    if(managed_shm_ == reinterpret_cast<void*>(-1)){
        AERROR << "attach shm failed.";
        shmctl(shmid, IPC_RMID, 0);
        return false;
    }

    indicator_ = new (managed_shm_) Indicator();

    if(indicator_ == nullptr){
        AERROR << "create indicator failed." ;
        shmdt(managed_shm_);
        managed_shm_ = nullptr;
        shmctl(shmid, IPC_RMID, 0);
        return false;
    }

    ADEBUG  << "open or create true.";
    return true;
    
}

bool ConditionNotifier::OpenOnly(){
    
    int shmid = shmget(key_, 0 , 0644);
    if(shmid == -1){
        AERROR << "get shm failed, error: " << strerror(errno);
        return false; 
    }

    //映射共享内存
    managed_shm_ = shmat(shmid, nullptr , 0);
    if(managed_shm_ == reinterpret_cast<void*>(-1)){
        AERROR << "attach shm failed.";
        shmctl(shmid, IPC_RMID, 0);
        return false;
    }

    indicator_ = reinterpret_cast<Indicator*>(managed_shm_);
    if(indicator_ == nullptr){
        AERROR << "get indicator failed." ;
        shmdt(managed_shm_);
        managed_shm_ = nullptr;
        return false;
    }

    ADEBUG << "Open true" ;

    return true;


}


//删除共享内存
bool ConditionNotifier::Remove(){
    int shmid = shmget(key_, 0 , 0644);
    if(shmid == -1 || shmctl(shmid, IPC_RMID,0) == -1){
        AERROR<< "remove shm failed, error code: " << strerror(errno) ;
        return false;
    }

    ADEBUG<< "remove success.";
    return true;
}

//shm detach 断开与共享内存的连接
void ConditionNotifier::Reset(){
    indicator_ = nullptr;
    if(managed_shm_ != nullptr){
        shmdt(managed_shm_);
        managed_shm_ = nullptr;
    }
}


}
}
}