#ifndef CMW_CONFIG_TRANSPORT_CONFIG_H_
#define CMW_CONFIG_TRANSPORT_CONFIG_H_

#include <cstdint>
#include <string>
#include <unordered_map>

namespace hnu    {
namespace cmw   {
namespace config {

//传输层使用的通讯方式
enum OptionalMode : int32_t {
    HYBRID = 0,
    INTRA = 1,
    SHM = 2,
    RTPS = 3,
    SHM_ZERO_COPY = 4,
    MODE_DEFAULT = 5,  // Let Node resolve the topic override and process default.
};

struct ShmMulticastLocator{
    std::string ip;
    uint32_t port = 0;
};

struct ShmConf {
    std::string notifier_type;
    std::string shm_type;
    ShmMulticastLocator shm_locator;
};


struct CommunicationMode{
    OptionalMode same_proc = INTRA;
    OptionalMode diff_proc = SHM;
    OptionalMode diff_host = RTPS;
};

struct TransportConf{
    ShmConf shm_conf;
    CommunicationMode communication_mode;
    OptionalMode default_mode = RTPS;
    std::unordered_map<std::string, OptionalMode> channel_modes;

    OptionalMode Resolve(const std::string& channel, OptionalMode requested = MODE_DEFAULT) const {
        if (requested != MODE_DEFAULT) return requested;
        const auto it = channel_modes.find(channel);
        return it == channel_modes.end() ? default_mode : it->second;
    }
};

    
}
}
}

#endif
