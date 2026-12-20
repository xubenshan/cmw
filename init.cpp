#include <cmw/init.h>
#include <cmw/common/log.h>
#include <cstdlib>
#include <string>
#include <cmw/common/global_data.h>
#include <cmw/discovery/topology_manager.h>
#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/task/task_manager.h>
#include <cmw/transport/dispatcher/rtps_dispatcher.h>
#include <cmw/transport/dispatcher/shm_dispatcher.h>
#include <cmw/transport/transport.h>

namespace hnu {
namespace cmw {


bool Init(const char* binary_name){
    if (GetState() != STATE_UNINITIALIZED) {
        return true;
    }
    //初始化日志
    std::string logfile_name = (std::string)binary_name + ".log";
    Logger_Init(logfile_name);

    //初始化 global_data
    auto global_data = common::GlobalData::Instance();
    if (!global_data || !global_data->ConfigValid()) {
        Logger::Instance()->close();
        return false;
    }

    SetState(STATE_INITIALIZED);
    std::atexit(Clear);

    return true;
}

void Clear() {
    if (GetState() == STATE_SHUTDOWN || GetState() == STATE_SHUTTING_DOWN) {
        return;
    }
    TaskManager::CheckShutdownContext();
    SetState(STATE_SHUTTING_DOWN);
    TaskManager::CleanUp();
    scheduler::CleanUp();
    discovery::TopologyManager::CleanUp();
    transport::ShmDispatcher::CleanUp();
    transport::RtpsDispatcher::CleanUp();
    transport::Transport::CleanUp();
    SetState(STATE_SHUTDOWN);
}

std::unique_ptr<Node> CreateNode(const std::string& node_name,
                                 const std::string& name_space) {
    return std::unique_ptr<Node>(new Node(node_name, name_space));
}

}
}
