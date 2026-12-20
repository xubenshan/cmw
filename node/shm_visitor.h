#ifndef CMW_NODE_SHM_VISITOR_H_
#define CMW_NODE_SHM_VISITOR_H_

#include <cmw/data/pending_queue.h>

namespace hnu {
namespace cmw {

// Retain the original visitor name for existing SHM callers.
template <typename T>
using ShmVisitor = data::PendingQueue<T>;

}  // namespace cmw
}  // namespace hnu
#endif
