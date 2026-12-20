#include <iostream>
#include <fstream>
#include <limits>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <vector>

#include <cmw/config/conf_parse.h>
#include <cmw/common/log.h>



namespace hnu {
namespace cmw {
namespace config {

using json = nlohmann::json;

namespace {
OptionalMode ParseMode(const json& value, const std::string& field) {
    if (value == "RTPS") return RTPS;
    if (value == "SHM") return SHM;
    if (value == "SHM_ZERO_COPY") return SHM_ZERO_COPY;
    throw std::invalid_argument("transport_conf." + field +
                                " must be RTPS, SHM or SHM_ZERO_COPY, got " + value.dump());
}
}  // namespace

// from_json 函数定义
void from_json(const json& j, InnerThread& thread) {
    if (j.contains("name")) j.at("name").get_to(thread.name);
    if (j.contains("cpuset")) j.at("cpuset").get_to(thread.cpuset);
    if (j.contains("policy")) j.at("policy").get_to(thread.policy);
    if (j.contains("prio")) j.at("prio").get_to(thread.prio);
}

void from_json(const json& j, ClassicTask& task) {
    if (j.contains("name")) j.at("name").get_to(task.name);
    if (j.contains("prio")) j.at("prio").get_to(task.prio);
    if (j.contains("group_name")) j.at("group_name").get_to(task.group_name);
}

void from_json(const json& j, SchedGroup& group) {
    if (j.contains("name")) j.at("name").get_to(group.name);
    if (j.contains("processor_num")) j.at("processor_num").get_to(group.processor_num);
    if (j.contains("affinity")) j.at("affinity").get_to(group.affinity);
    if (j.contains("cpuset")) j.at("cpuset").get_to(group.cpuset);
    if (j.contains("processor_policy")) j.at("processor_policy").get_to(group.processor_policy);
    if (j.contains("processor_prio")) j.at("processor_prio").get_to(group.processor_prio);
    if (j.contains("tasks")) group.tasks = j.at("tasks").get<std::vector<ClassicTask>>();
}

void from_json(const json& j, ClassicConf& classic_conf) {
    if (j.contains("groups")) classic_conf.groups = j.at("groups").get<std::vector<SchedGroup>>();
}

void from_json(const json& j, SchedulerConf& scheduler_conf) {
    if (j.contains("policy")) j.at("policy").get_to(scheduler_conf.policy);
    if (j.contains("async_queue_capacity")) {
        const auto& capacity = j.at("async_queue_capacity");
        if (!capacity.is_number_unsigned() || capacity.get<uint64_t>() == 0 ||
            capacity.get<uint64_t>() > std::numeric_limits<uint32_t>::max()) {
            throw std::invalid_argument("scheduler_conf.async_queue_capacity must be a positive uint32");
        }
        capacity.get_to(scheduler_conf.async_queue_capacity);
    }
    if (j.contains("routine_num")) j.at("routine_num").get_to(scheduler_conf.routine_num);
    if (j.contains("default_proc_num")) j.at("default_proc_num").get_to(scheduler_conf.default_proc_num);
    if (j.contains("process_level_cpuset")) j.at("process_level_cpuset").get_to(scheduler_conf.process_level_cpuset);
    if (j.contains("threads")) scheduler_conf.threads = j.at("threads").get<std::vector<InnerThread>>();
    if (j.contains("classic_conf")) scheduler_conf.classic_conf = j.at("classic_conf").get<ClassicConf>();
}

void from_json(const json& j, TransportConf& transport_conf) {
    if (!j.is_object()) throw std::invalid_argument("transport_conf must be an object");
    for (auto it = j.begin(); it != j.end(); ++it) {
        if (it.key() == "default_mode") {
            transport_conf.default_mode = ParseMode(it.value(), it.key());
        } else if (it.key() == "channel_modes") {
            const auto& channels = it.value();
            if (!channels.is_object()) {
                throw std::invalid_argument("transport_conf.channel_modes must be an object");
            }
            for (auto mode = channels.begin(); mode != channels.end(); ++mode) {
                if (mode.key().empty()) {
                    throw std::invalid_argument("transport_conf.channel_modes has an empty channel");
                }
                transport_conf.channel_modes[mode.key()] =
                    ParseMode(mode.value(), "channel_modes[" + mode.key() + "]");
            }
        } else if (it.key() != "shm_conf" && it.key() != "communication_mode") {
            throw std::invalid_argument("unknown transport_conf field: " + it.key());
        }
    }
}

void from_json(const json& j, CmwConfig& cmw_config) {
    if (!j.is_object()) throw std::invalid_argument("CMW configuration must be an object");
    if (j.contains("scheduler_conf")) j.at("scheduler_conf").get_to(cmw_config.scheduler_conf);
    if (j.contains("transport_conf")) j.at("transport_conf").get_to(cmw_config.transport_conf);
}

bool GetCmwConfFromFile(const std::string& file_path, CmwConfig* config){
    if (config == nullptr) {
        AERROR << "Error: CmwConfig pointer is null.";
        return false;
    }
    std::ifstream file(file_path);
    if (!file.is_open()) {
        AERROR << "Failed to open the JSON file: " << file_path;
        return false;
    }

    try {
        *config = json::parse(file).get<CmwConfig>();
        return true;
    } catch (const std::exception& error) {
        AERROR << "Invalid CMW configuration " << file_path << ": " << error.what();
        return false;
    }
}


}
}
}
