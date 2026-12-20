#ifndef CMW_NODE_TRANSPORT_MODE_H_
#define CMW_NODE_TRANSPORT_MODE_H_

#include <cmw/common/global_data.h>
#include <cmw/config/RoleAttributes.h>

namespace hnu {
namespace cmw {

inline config::OptionalMode ResolveTransportMode(
        const std::string& channel, config::OptionalMode requested = config::MODE_DEFAULT) {
    const auto* global = common::GlobalData::Instance();
    if (!global || !global->ConfigValid()) return config::MODE_DEFAULT;
    return global->Config().transport_conf.Resolve(channel, requested);
}

inline bool SupportsTransportMode(config::OptionalMode mode, bool loaned) {
    return loaned ? mode == config::SHM_ZERO_COPY
                  : mode == config::SHM || mode == config::RTPS;
}

}  // namespace cmw
}  // namespace hnu
#endif
