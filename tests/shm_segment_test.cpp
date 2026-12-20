#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

#include <unistd.h>

#include <cmw/common/util.h>
#include <cmw/transport/shm/xsi_segment.h>

namespace {

using hnu::cmw::transport::ReadableBlock;
using hnu::cmw::transport::ShmConf;
using hnu::cmw::transport::WritableBlock;
using hnu::cmw::transport::XsiSegment;

bool CheckSegment() {
    const auto channel = hnu::cmw::common::Hash(
        "/cmw/test/shm/segment/" + std::to_string(getpid()));
    XsiSegment writer(channel);
    XsiSegment reader(channel);
    WritableBlock wb;
    if (writer.AcquireBlockToWrite(ShmConf::MaxMessageSize() + 1, &wb)) {
        std::cerr << "accepted an oversized message\n";
        return false;
    }

    // Attach the reader to the original mapping, then grow to fewer blocks.
    if (!writer.AcquireBlockToWrite(64, &wb)) {
        return false;
    }
    wb.block->set_msg_size(64);
    writer.ReleaseWrittenBlock(wb);
    ReadableBlock rb;
    rb.index = wb.index;
    if (!reader.AcquireBlockToRead(&rb)) {
        return false;
    }
    reader.ReleaseReadBlock(rb);

    constexpr size_t size = 4 * 1024 * 1024;
    ShmConf large(size);
    if (!writer.AcquireBlockToWrite(size, &wb)) {
        return false;
    }
    wb.buf[size - 1] = 42;
    wb.block->set_msg_size(size);
    writer.ReleaseWrittenBlock(wb);

    rb.index = large.block_num();
    if (reader.AcquireBlockToRead(&rb)) {
        std::cerr << "accepted stale block index after remapping\n";
        return false;
    }
    rb.index = wb.index;
    if (!reader.AcquireBlockToRead(&rb) || rb.block->msg_size() != size ||
        rb.buf[size - 1] != 42) {
        std::cerr << "failed to read large sample after remapping\n";
        return false;
    }
    reader.ReleaseReadBlock(rb);

    if (!writer.AcquireBlockToWrite(64, &wb)) {
        return false;
    }
    wb.block->set_msg_size(64);
    wb.block->set_msg_info_size(large.block_buf_size());
    writer.ReleaseWrittenBlock(wb);
    rb.index = wb.index;
    if (reader.AcquireBlockToRead(&rb)) {
        std::cerr << "accepted metadata outside its block\n";
        return false;
    }

    // Reacquiring every block also checks that the rejected read unlocked it.
    std::vector<WritableBlock> held(large.block_num());
    for (auto& block : held) {
        if (!writer.AcquireBlockToWrite(64, &block)) {
            return false;
        }
    }
    if (writer.AcquireBlockToWrite(64, &wb)) {
        std::cerr << "reused a locked block\n";
        return false;
    }
    for (const auto& block : held) {
        writer.ReleaseWrittenBlock(block);
    }
    return true;
}

}  // namespace

int main() {
    return CheckSegment() ? 0 : 1;
}
