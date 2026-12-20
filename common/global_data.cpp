#include <cmw/common/global_data.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <cerrno>
#include <cstdlib>
#include <mutex>
#include <cmw/common/file.h>
#include <cmw/common/util.h>
#include <cmw/common/log.h>
#include <cmw/config/conf_parse.h>
#include <cmw/common/environment.h>

namespace hnu {
namespace cmw {
namespace common {

//类中静态成员是类的一部分，但是不是类的实例的一部分，因此需要在此定义
AtomicHashMap<uint64_t, std::string, 256> GlobalData::channel_id_map_;
AtomicHashMap<uint64_t, std::string, 512> GlobalData::node_id_map_;
AtomicHashMap<uint64_t, std::string, 256> GlobalData::task_id_map_;

namespace {

std::string ProgramPath() {
    // readlink does not append a terminator. Retry if the path filled the buffer.
    std::string path(256, '\0');
    for (;;) {
        const auto len = readlink("/proc/self/exe", &path[0], path.size());
        if (len < 0) return {};
        if (static_cast<size_t>(len) < path.size()) {
            path.resize(len);
            return path;
        }
        path.resize(path.size() * 2);
    }
}

}  // namespace

GlobalData::GlobalData() {
    config_valid_ = InitHostInfo() && InitConfig();
    porcess_id_ = getpid();
    const auto path = ProgramPath();
    process_group_ = (path.empty() ? "cmw_default" : GetFileName(path)) +
                     "_" + std::to_string(porcess_id_);
}

void GlobalData::SetComponentNums(const int component_nums) {
  component_nums_ = component_nums;
}

int GlobalData::ComponentNums() const { return component_nums_; }

bool GlobalData::InitHostInfo() {
    char host_name[1024]{};
    if (gethostname(host_name, sizeof(host_name) - 1) != 0) {
        AERROR << "Cannot read the local host name.";
        return false;
    }
    host_name_ = host_name;

    // One address for all participants, discovery metadata and SHM keys.
    // Do not let NIC enumeration order change the identity of a local process.
    const char* configured = std::getenv("CMW_IP");
    const char* ip = configured ? configured : "127.0.0.1";
    in_addr address{};
    if (inet_pton(AF_INET, ip, &address) != 1) {
        AERROR << "CMW_IP must be an IPv4 address, got '" << ip << "'.";
        return false;
    }
    host_ip_ = ip;
    return true;
}

GlobalData::~GlobalData() {}
int GlobalData::ProcessId() const { return porcess_id_; }
void GlobalData::SetProcessGroup(const std::string& process_group) {
  process_group_ = process_group;
}
const std::string& GlobalData::ProcessGroup() const { return process_group_; }


const std::string& GlobalData::HostIp() const { return host_ip_; }
const std::string& GlobalData::HostName() const { return host_name_; }

// 读取 cmw/conf/cmw.pb.conf并解析
bool GlobalData::InitConfig() {
  const auto config_path = GetAbsolutePath(WorkRoot(), "conf/cmw.pb.conf");
  // A missing file is optional. A dangling link or unreadable file is an error.
  struct stat info;
  if (lstat(config_path.c_str(), &info) != 0 && errno == ENOENT) {
    AINFO << "No " << config_path << ", using built-in defaults.";
    return true;
  }
  return config::GetCmwConfFromFile(config_path, &config_);
}

const CmwConfig& GlobalData::Config() const { return config_; }

namespace {

// Each registry owns its writer lock. Resolve collisions and publish the first
// mapping in one critical section. Names stay immutable for concurrent readers.
template <typename Registry>
uint64_t RegisterName(Registry& registry, std::mutex& mutex,
                      const std::string& name, const char* kind) {
    uint64_t id = Hash(name);
    std::lock_guard<std::mutex> lock(mutex);
    std::string* registered = nullptr;
    while (registry.Get(id, &registered)) {
        if (*registered == name) return id;
        AWARN << kind << " name hash collision: " << name << " <=> " << *registered;
        ++id;
    }
    registry.Set(id, name);
    return id;
}

}  // namespace

uint64_t GlobalData::RegisterChannel(const std::string& channel) {
    static std::mutex mutex;
    return RegisterName(channel_id_map_, mutex, channel, "Channel");
}

uint64_t GlobalData::RegisterNode(const std::string& node_name) {
    static std::mutex mutex;
    return RegisterName(node_id_map_, mutex, node_name, "Node");
}

uint64_t GlobalData::RegisterTaskName(const std::string& task_name) {
    static std::mutex mutex;
    return RegisterName(task_id_map_, mutex, task_name, "Task");
}

std::string GlobalData::GetChannelById(uint64_t id) {
    std::string name;
    channel_id_map_.Get(id, &name);
    return name;
}

std::string GlobalData::GetTaskNameById(uint64_t id) {
    std::string name;
    task_id_map_.Get(id, &name);
    return name;
}

}  // namespace common
}  // namespace cmw
}  // namespace hnu
