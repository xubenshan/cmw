#ifndef CMW_CONFIG_ROLEATTRIBUTES_H_
#define CMW_CONFIG_ROLEATTRIBUTES_H_

#include <string>

#include <cmw/config/qos_profile.h>
#include <cmw/config/transport_config.h>
#include <cmw/serialize/serializable.h>
#include <cmw/serialize/data_stream.h>
namespace hnu    {
namespace cmw   {
namespace config {
using namespace serialize;

/**/
struct RoleAttributes : public Serializable
{
    std::string host_name;       //主机名
    std::string host_ip;         //主机IP
    int32_t process_id = 0;      //进程ID

    std::string channel_name;    // channel name
    uint64_t channel_id = 0;     // hash value of channel_name

    QosProfile qos_profile;      //Qos配置策略
    uint64_t id = 0;             // endpoint ID

    std::string node_name;       // node name
    uint64_t node_id = 0;        // hash value of node_name
    
    std::string message_type;    // 消息类型

    OptionalMode transport_mode = MODE_DEFAULT;

    OptionalMode DiscoveryMode() const {
        return transport_mode == MODE_DEFAULT ? RTPS : transport_mode;
    }

    void serialize(DataStream& stream) const override {
        const char type = DataStream::CUSTOM;
        stream.write(&type, 1);
        // RTPS keeps the original bytes. An integer before host_name marks
        // SHM, so a truncated SHM packet cannot be mistaken for legacy RTPS.
        if (DiscoveryMode() != RTPS) {
            stream.write(transport_mode);
        }
        stream.write_args(host_name, host_ip, process_id, channel_name, qos_profile,
                          id, node_name, node_id, message_type, channel_id);
    }

    bool unserialize(DataStream& stream) override {
        char type;
        if (!stream.read(&type, 1) || type != DataStream::CUSTOM) {
            return false;
        }
        // A failed integer read leaves the legacy STRING tag untouched.
        transport_mode = RTPS;
        if (stream.read(transport_mode) &&
            transport_mode != SHM && transport_mode != SHM_ZERO_COPY) {
            return false;
        }
        return stream.read_args(host_name, host_ip, process_id, channel_name, qos_profile,
                                id, node_name, node_id, message_type, channel_id);
    }
};


}
}
}



#endif
