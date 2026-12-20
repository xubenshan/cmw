#include <cmw/transport/shm/segment.h>

#include <cmw/common/log.h>

namespace hnu {
namespace cmw {
namespace transport {

Segment::Segment(uint64_t channel_id)
    : init_(false),
      conf_(),
      channel_id_(channel_id),
      state_(nullptr),
      blocks_(nullptr),
      managed_shm_(nullptr),
      block_buf_lock_(),
      block_buf_addrs_() {}

bool Segment::AcquireBlockToWrite(std::size_t msg_size, WritableBlock* writable_block) {
    RETURN_VAL_IF_NULL(writable_block, false);
    if (msg_size > ShmConf::MaxMessageSize()) {
        AERROR << "SHM message exceeds the largest block: " << msg_size;
        return false;
    }
    if (!init_) {
        // Size the first mapping for the actual sample. An existing segment
        // may still use a smaller size class and must be checked below.
        conf_.Update(msg_size);
        if (!OpenOrCreate()) {
            AERROR << "Cannot open SHM segment for writing";
            return false;
        }
    }
    if (state_->need_remap() && !Remap()) {
        AERROR << "Cannot remap SHM segment for writing";
        return false;
    }
    if (msg_size > conf_.ceiling_msg_size() &&
        (!Recreate(msg_size) || msg_size > conf_.ceiling_msg_size())) {
        AERROR << "Cannot grow SHM segment to fit " << msg_size << " bytes";
        return false;
    }

    const auto index = GetNextWritableBlockIndex();
    if (index >= conf_.block_num()) {
        return false;
    }
    writable_block->index = index;
    writable_block->block = &blocks_[index];
    writable_block->buf = block_buf_addrs_.at(index);
    return true;
}

void Segment::ReleaseWrittenBlock(const WritableBlock& writable_block) {
    if (writable_block.index < conf_.block_num()) {
        blocks_[writable_block.index].ReleaseWriteLock();
    }
}

bool Segment::AcquireBlockToRead(ReadableBlock* readable_block) {
    RETURN_VAL_IF_NULL(readable_block, false);
    if (!init_ && !OpenOnly()) {
        return false;
    }
    if (state_->need_remap() && !Remap()) {
        return false;
    }

    // Growing a segment reduces the number of blocks. A queued notification
    // may still contain an index from the previous mapping.
    const auto index = readable_block->index;
    if (index >= conf_.block_num() || !blocks_[index].TryLockForRead()) {
        return false;
    }
    Block& block = blocks_[index];
    if (block.msg_size() > conf_.ceiling_msg_size() ||
        block.msg_info_size() > conf_.block_buf_size() - block.msg_size()) {
        block.ReleaseReadLock();
        AWARN << "Invalid SHM block lengths on channel " << channel_id_;
        return false;
    }
    readable_block->block = &block;
    readable_block->buf = block_buf_addrs_.at(index);
    return true;
}

void Segment::ReleaseReadBlock(const ReadableBlock& readable_block) {
    if (readable_block.index < conf_.block_num()) {
        blocks_[readable_block.index].ReleaseReadLock();
    }
}

bool Segment::Destroy() {
    if (!init_) {
        return true;
    }
    init_ = false;
    state_->DecreaseReferenceCounts();
    // A stale mapping no longer owns the key, which may now refer to a
    // replacement segment. Always detach our own mapping.
    const bool remove = !state_->need_remap() && state_->reference_counts() == 0;
    const bool ok = !remove || Remove();
    Reset();
    return ok;
}

bool Segment::Remap() {
    init_ = false;
    Reset();
    return OpenOnly();
}

bool Segment::Recreate(const uint64_t& msg_size) {
    init_ = false;
    state_->set_need_remap(true);
    Reset();
    Remove();
    conf_.Update(msg_size);
    return OpenOrCreate();
}

uint32_t Segment::GetNextWritableBlockIndex() {
    // A slow or stopped consumer can pin blocks. Report backpressure to the
    // publisher after one pass instead of spinning forever.
    const auto block_num = conf_.block_num();
    for (uint32_t attempt = 0; attempt < block_num; ++attempt) {
        const uint32_t index = state_->FetchAddSeq(1) % block_num;
        if (blocks_[index].TryLockForWrite()) {
            return index;
        }
    }
    return UINT32_MAX;
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
