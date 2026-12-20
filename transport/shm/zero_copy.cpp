#include <cmw/transport/shm/zero_copy.h>

#include <utility>

#include <cmw/common/global_data.h>
#include <cmw/common/util.h>
#include <cmw/transport/dispatcher/shm_dispatcher.h>
#include <cmw/transport/shm/shm_queue.h>

namespace hnu {
namespace cmw {
namespace transport {

WritableLoan::WritableLoan(WritableLoan&& other) noexcept {
    *this = std::move(other);
}

WritableLoan& WritableLoan::operator=(WritableLoan&& other) noexcept {
    if (this != &other) {
        Cancel();
        queue_ = std::move(other.queue_);
        data_ = std::exchange(other.data_, nullptr);
        size_ = std::exchange(other.size_, 0);
    }
    return *this;
}

void WritableLoan::Cancel() {
    if (queue_) queue_->ReleaseWriter();
    queue_.reset();
    data_ = nullptr;
    size_ = 0;
}

ReadableLoan::~ReadableLoan() {
    if (queue_) queue_->ReleaseRead(position_);
}

ZeroCopyTransmitter::ZeroCopyTransmitter(const RoleAttributes& attr) : Endpoint(attr) {
    const auto host = common::Hash(common::GlobalData::Instance()->HostIp());
    queue_ = ShmQueue::OpenLoaned(host, attr.channel_id, false);
    enabled_ = static_cast<bool>(queue_);
}

WritableLoan ZeroCopyTransmitter::Loan(size_t bytes) {
    WritableLoan loan;
    if (queue_ && (loan.data_ = queue_->Reserve(bytes))) {
        loan.queue_ = queue_;
        loan.size_ = bytes;
    }
    return loan;
}

bool ZeroCopyTransmitter::Publish(WritableLoan&& loan) {
    if (!loan || loan.queue_ != queue_) return false;
    // The outstanding writer reservation serializes sequence allocation.
    return Publish(std::move(loan), MessageInfo(id_, ++sequence_));
}

bool ZeroCopyTransmitter::Publish(WritableLoan&& loan, const MessageInfo& info) {
    if (!loan || loan.queue_ != queue_) return false;
    const bool published = queue_->Commit(loan.size_, info);
    loan.Cancel();  // Release the reservation without modifying the shared bytes.
    return published;
}

ZeroCopyReceiver::ZeroCopyReceiver(const RoleAttributes& attr, Listener listener)
    : Endpoint(attr) {
    if (!listener) return;
    // Two subscribers can share user-supplied role attributes. Use this
    // endpoint's own identity as the connection key so they detach separately.
    enabled_ = ShmDispatcher::Instance()->AddLoanListener(
        attr_.channel_id, id_.HashValue(), [callback = std::move(listener), self = attr_](
                   const std::shared_ptr<const ReadableLoan>& loan, const MessageInfo& info) {
            callback(loan, info, self);
        });
}

ZeroCopyReceiver::~ZeroCopyReceiver() {
    if (enabled_) ShmDispatcher::Instance()->RemoveLoanListener(attr_.channel_id, id_.HashValue());
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
