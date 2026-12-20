#include <cmw/discovery/specific_manager/channel_manager.h>
#include <cmw/common/log.h>
#include <cmw/common/global_data.h>
#include <cmw/serialize/data_stream.h>
#include <utility>

namespace hnu {
namespace cmw {
namespace discovery{ 
namespace {

// Graph joins publishers and subscribers by edge value. Length-prefixed
// strings keep the two host fields unambiguous even when they contain '_'.
std::string GraphChannel(const RoleAttributes& attr) {
    serialize::DataStream key;
    const auto mode = attr.DiscoveryMode();
    key.write_args(attr.channel_id, mode);
    if (mode != RTPS) key.write_args(attr.host_name, attr.host_ip);
    return std::string(key.data(), key.size());
}

void GetMatchingRoles(const RoleAttributes& endpoint, MultiValueWarehouse& warehouse,
                      ChannelManager::RoleAttrVec* matches) {
    RETURN_IF_NULL(matches);
    const auto mode = endpoint.DiscoveryMode();
    const auto key = endpoint.channel_id ? endpoint.channel_id
                                        : common::GlobalData::RegisterChannel(endpoint.channel_name);
    std::vector<RolePtr> candidates;
    warehouse.Search(key, &candidates);
    for (const auto& role : candidates) {
        const auto& peer = role->attributes();
        if (peer.transport_mode != mode) continue;
        if (mode != RTPS && (peer.host_ip != endpoint.host_ip ||
                             peer.host_name != endpoint.host_name)) continue;
        matches->push_back(peer);
    }
}

void GetMatchingNodes(const ChannelManager::RoleAttrVec& endpoints, MultiValueWarehouse& peers,
                      ChannelManager::RoleAttrVec* nodes) {
    std::unordered_set<std::string> channels, names;
    for (const auto& endpoint : endpoints) {
        if (!channels.insert(GraphChannel(endpoint)).second) continue;
        ChannelManager::RoleAttrVec matches;
        GetMatchingRoles(endpoint, peers, &matches);
        for (const auto& peer : matches) {
            if (!names.insert(peer.node_name).second) continue;
            RoleAttributes node;
            node.host_name = peer.host_name;
            node.host_ip = peer.host_ip;
            node.process_id = peer.process_id;
            node.node_name = peer.node_name;
            node.node_id = peer.node_id;
            nodes->push_back(std::move(node));
        }
    }
}

}  // namespace


ChannelManager::ChannelManager() {
    allowed_role_ |= 1 << RoleType::ROLE_WRITER;
    allowed_role_ |= 1 << RoleType::ROLE_READER;
    change_type_ = ChangeType::CHANGE_CHANNEL;
    channel_name_ = "channel_change_broadcast";
}


ChannelManager::~ChannelManager() {}

bool ChannelManager::Check(const RoleAttributes& attr){
    RETURN_VAL_IF(attr.channel_name.empty(),false);
    RETURN_VAL_IF(!attr.channel_id, false);
    RETURN_VAL_IF(!attr.id, false);
    const auto mode = attr.DiscoveryMode();
    return mode == RTPS || mode == SHM || mode == SHM_ZERO_COPY;
}


bool ChannelManager::IsMessageTypeMatching(const std::string& lhs, const std::string& rhs){
    if(lhs == rhs){
        return true;
    }


    return false;
}

//拿到所有的channel_name，保存到channels中
void ChannelManager::GetChannelNames(std::vector<std::string>* channels){
    RETURN_IF_NULL(channels);

    std::unordered_set<std::string>  local_channels;
    std::vector<RolePtr> roles;
    channel_writers_.GetAllRoles(&roles);
    channel_readers_.GetAllRoles(&roles);

    for(auto role : roles){
        local_channels.emplace(role->attributes().channel_name);
    }

    //转移所有权，尾插
    std::move(local_channels.begin() , local_channels.end() , std::back_inserter(*channels));

}


//获取MsgType
void ChannelManager::GetMsgType(const std::string& channel_name,
                                std::string* msg_type){

    RETURN_IF_NULL(msg_type);
    uint64_t key = common::GlobalData::RegisterChannel(channel_name);
    RolePtr writer = nullptr;
    if(!channel_writers_.Search(key , &writer)){
        std::cout << "cannot find writer of channel: " << channel_name
            << " key: " << key << std::endl;
             return;
    }

    if(!writer->attributes().message_type.empty())
    {
        *msg_type = writer->attributes().message_type;
    }
}

bool ChannelManager::HasWriter(const std::string& channel_name)
{
    uint64_t key = common::GlobalData::RegisterChannel(channel_name);
    return channel_writers_.Search(key);
}

void ChannelManager::GetWriters(RoleAttrVec* writers) {
  RETURN_IF_NULL(writers);
  channel_writers_.GetAllRoles(writers);
}

bool ChannelManager::HasReader(const std::string& channel_name) {
  uint64_t key = common::GlobalData::RegisterChannel(channel_name);
  return channel_readers_.Search(key);
}

void ChannelManager::GetReaders(RoleAttrVec* readers) {
  RETURN_IF_NULL(readers);
  channel_readers_.GetAllRoles(readers);
}


void ChannelManager::GetWritersOfChannel(const std::string& channel_name,
                                         RoleAttrVec* writers){
    RETURN_IF_NULL(writers);
    uint64_t key = common::GlobalData::RegisterChannel(channel_name);
    channel_writers_.Search(key , writers);
}


void ChannelManager::GetReadersOfChannel(const std::string& channel_name,
                                        RoleAttrVec* readers){
    RETURN_IF_NULL(readers);
    uint64_t key = common::GlobalData::RegisterChannel(channel_name);
    channel_readers_.Search(key , readers);
}

void ChannelManager::GetMatchingReaders(const RoleAttributes& writer, RoleAttrVec* readers) {
    GetMatchingRoles(writer, channel_readers_, readers);
}

void ChannelManager::GetMatchingWriters(const RoleAttributes& reader, RoleAttrVec* writers) {
    GetMatchingRoles(reader, channel_writers_, writers);
}

void ChannelManager::GetReadersOfNode(const std::string& node_name,
                                      RoleAttrVec* readers) {
  RETURN_IF_NULL(readers);
  uint64_t key = common::GlobalData::RegisterNode(node_name);
  node_readers_.Search(key, readers);
}

void ChannelManager::GetWritersOfNode(const std::string& node_name,
                                      RoleAttrVec* writers) {
  RETURN_IF_NULL(writers);
  uint64_t key = common::GlobalData::RegisterNode(node_name);
  node_writers_.Search(key, writers);
}

void ChannelManager::ScanMessageType(const ChangeMsg& msg){

    std::string role_type("reader");
    if(msg.role_type == RoleType::ROLE_WRITER){
        role_type = "writer";
    }

    RoleAttrVec existed_writers;
    GetMatchingWriters(msg.role_attr, &existed_writers);

    for(auto& w_attr : existed_writers){
        if(!IsMessageTypeMatching(w_attr.message_type , msg.role_attr.message_type)){
            std::cout << "newly added " << role_type << "(belongs to node["
             << msg.role_attr.node_name << "])"
             << "'s message type[" << msg.role_attr.message_type
             << "] does not match the exsited writer(belongs to node["
             << w_attr.node_name << "])'s message type["
             << w_attr.message_type << "]." << std::endl;
        }
    }

    RoleAttrVec existed_readers;

    GetMatchingReaders(msg.role_attr, &existed_readers);
    for(auto& r_attr : existed_readers){
        if (!IsMessageTypeMatching(msg.role_attr.message_type,
                               r_attr.message_type)) {
            std::cout << "newly added " << role_type << "(belongs to node["
             << msg.role_attr.node_name << "])"
             << "'s message type[" << msg.role_attr.message_type
             << "] does not match the exsited reader(belongs to node["
             << r_attr.node_name << "])'s message type["
             << r_attr.message_type << "]." << std::endl;
      }
    }
}


void ChannelManager::DisposeJoin(const ChangeMsg& msg){
    ScanMessageType(msg);

    //以Node作为顶点
    Vertice v(msg.role_attr.node_name);

    Edge e;
    e.set_value(GraphChannel(msg.role_attr));

    //把writer作为出发顶点，reader作为目标顶点
    if(msg.role_type == RoleType::ROLE_WRITER){
        //
        
        auto role = std::make_shared<RoleWriter>(msg.role_attr, msg.timestamp);
        node_writers_.Add(role->attributes().node_id , role);
        channel_writers_.Add(role->attributes().channel_id, role);
        //设置此边的出发顶点
        e.set_src(v);
    } else {
        auto role = std::make_shared<RoleReader>(msg.role_attr , msg.timestamp);
        node_readers_.Add(role->attributes().node_id, role);
        channel_readers_.Add(role->attributes().channel_id, role);
        //设置此边的目标顶点
        e.set_dst(v);
    }
    //将此边加入图中
    node_graph_.Insert(e);
}

void ChannelManager::DisposeLeave(const ChangeMsg& msg){

    Vertice v(msg.role_attr.node_name);
    Edge e;
    e.set_value(GraphChannel(msg.role_attr));
    if(msg.role_type == RoleType::ROLE_WRITER){
        auto role = std::make_shared<RoleWriter>(msg.role_attr, msg.timestamp);
        node_writers_.Remove(role->attributes().node_id , role);
        channel_writers_.Remove(role->attributes().channel_id, role);
        e.set_src(v);
    } else {
        auto role = std::make_shared<RoleReader>(msg.role_attr , msg.timestamp);
        node_readers_.Remove(role->attributes().node_id, role);
        channel_readers_.Remove(role->attributes().channel_id, role);
        //设置此边的目标顶点
        e.set_dst(v);
    }

    // Graph stores one vertex per node and direction. Other endpoints on
    // this node may still be using the same channel and transport.
    RoleAttrVec remaining;
    GetMatchingRoles(msg.role_attr,
                     msg.role_type == ROLE_WRITER ? channel_writers_ : channel_readers_,
                     &remaining);
    for (const auto& peer : remaining) {
        if (peer.node_name == msg.role_attr.node_name) return;
    }
    node_graph_.Delete(e);

}

void ChannelManager::Dispose(const ChangeMsg& msg){
    if(msg.operate_type == OperateType::OPT_JOIN){
        DisposeJoin(msg);
    } else {
        DisposeLeave(msg);
    }
    Notify(msg);
}


void ChannelManager::GetUpstreamOfNode(const std::string& node_name,
                                       RoleAttrVec* upstream_nodes) {
    RETURN_IF_NULL(upstream_nodes);
    RoleAttrVec readers;
    GetReadersOfNode(node_name, &readers);
    GetMatchingNodes(readers, channel_writers_, upstream_nodes);
}

void ChannelManager::GetDownstreamOfNode(const std::string& node_name,
                                         RoleAttrVec* downstream_nodes) {
    RETURN_IF_NULL(downstream_nodes);
    RoleAttrVec writers;
    GetWritersOfNode(node_name, &writers);
    GetMatchingNodes(writers, channel_readers_, downstream_nodes);
}


FlowDirection ChannelManager::GetFlowDirection(const std::string& lhs_node_name,
                                     const std::string& rhs_node_name){
    Vertice lhs(lhs_node_name);
    Vertice rhs(rhs_node_name);
    return node_graph_.GetDirectionOf(lhs , rhs);        

}
void ChannelManager::OnTopoModuleLeave(const std::string& host_name,
                                       int process_id)
{

    RETURN_IF(!is_discovery_started_.load())

    // A participant departure identifies a process, not an individual endpoint.
    auto remove_roles = [&](MultiValueWarehouse& warehouse, RoleType type) {
        std::vector<RolePtr> roles;
        warehouse.GetAllRoles(&roles);
        for (const auto& role : roles) {
            const auto& attr = role->attributes();
            if (attr.host_name != host_name || attr.process_id != process_id) continue;
            ChangeMsg msg;
            Convert(attr, type, OPT_LEAVE, &msg);
            Dispose(msg);
        }
    };
    remove_roles(channel_writers_, ROLE_WRITER);
    remove_roles(channel_readers_, ROLE_READER);
}


}
}
}
