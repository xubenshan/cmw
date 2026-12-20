#ifndef CMW_CONFIG_ROLEATTRIBUTES_H_
#define CMW_CONFIG_ROLEATTRIBUTES_H_

#include <string>

#include <cmw/config/qos_profile.h>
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

    // Append the ID so existing discovery readers can still decode the prefix.
    SERIALIZE(host_name, host_ip, process_id, channel_name, qos_profile, id,
              node_name, node_id, message_type, channel_id)
};


}
}
}



#endif
