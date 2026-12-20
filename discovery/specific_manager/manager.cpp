
#include <cmw/discovery/specific_manager/manager.h>
#include <cmw/common/global_data.h>
#include <fastrtps/rtps/RTPSDomain.h>
#include <cmw/transport/rtps/attributes_filler.h>
#include <cmw/transport/qos/qos_profile_conf.h>
#include <cmw/transport/rtps/participant.h>
#include <fastrtps/rtps/reader/RTPSReader.h>
#include <cmw/time/time.h>
#include <cmw/serialize/data_stream.h>
#include <cmw/common/log.h>

namespace hnu {
namespace cmw {
namespace discovery{ 

using namespace transport;
Manager::Manager()
    : is_shutdown_(false),
      is_discovery_started_(false),
      allowed_role_(0),
      change_type_(ChangeType::CHANGE_PARTICIPANT),
      channel_name_("") {
  host_name_ = common::GlobalData::Instance()->HostName();
  process_id_ = common::GlobalData::Instance()->ProcessId();
}

Manager::~Manager() { Shutdown(); }

//开启服务发现机制
bool Manager::StartDiscovery(RtpsParticipant* participant){
    if (participant == nullptr) {
        return false;
    }
    //将is_discovery_started_标志位设置为true
    if (is_discovery_started_.exchange(true)) {
        return true;
    }

    //创建 rtpsWriter 和 rtspReader
    if(!CreateWriter(participant) || !CreateReader(participant)){
        AERROR << "create writer or reader failed.";
        StopDiscovery();
        return false;
    }
    return true;
}

//终止服务发现机制
void Manager::StopDiscovery(){
    if (!is_discovery_started_.exchange(false)) {
        return;
    }
    {
        std::lock_guard<std::mutex> lg(lock_);
        writer_.Close();
    }
    if (reader_) {
        RTPSDomain::removeRTPSReader(reader_);
        reader_ = nullptr;
    }
    reader_history_.reset();
    listener_.reset();
}

void Manager::Shutdown(){
    if(is_shutdown_.exchange(true)){
        return;
    }
    StopDiscovery();
    //信号槽取消对槽函数的绑定
    signal_.DisconnectAllSlots();
}


/*加入拓扑网络*/
bool Manager::Join(const RoleAttributes& attr, RoleType role,
                  bool need_write ){
    if(is_shutdown_.load()){
        ADEBUG << "the manager has been shut down.";
        return false;
    }    

    //判断是否是允许的role
    RETURN_VAL_IF(!((1 << role) & allowed_role_), false);
    //判断配置信息是否为空
    RETURN_VAL_IF(!Check(attr), false);
    //创建一个msg
    ChangeMsg msg;
    //填充msg
    Convert(attr, role, OperateType::OPT_JOIN, &msg);
    //处理msg
    Dispose(msg);
    //广播msg
    if (need_write) {
        return Write(msg);
    }
    return true;
}

/*离开拓扑网络*/
bool Manager::Leave(const RoleAttributes& attr, RoleType role){
    if(is_shutdown_.load()){
        ADEBUG << "the manager has been shut down.";
        return false;
    }   
    RETURN_VAL_IF(!((1 << role) & allowed_role_), false);
    RETURN_VAL_IF(!Check(attr), false);
    ChangeMsg msg;
    Convert(attr, role, OperateType::OPT_LEAVE, &msg);
    Dispose(msg);
    if (NeedPublish(msg)) {
        return Write(msg);
    }
  return true;
}

//添加回调函数，绑定信号槽
Manager::ChangeConnection Manager::AddChangeListener(const ChangeFunc& func){
   return  signal_.Connect(func);
}

//移除回调函数，
void Manager::RemoveChangeListener(const ChangeConnection& conn) {
  auto local_conn = conn;
  //信号内部会删除此槽函数
  local_conn.Disconnect();
}

bool Manager::CreateReader(RtpsParticipant* participant) {
    RtpsReaderAttributes attr;
    if (!AttributesFiller::FillInReaderAttr(
            channel_name_, QosProfileConf::QOS_PROFILE_TOPO_CHANGE, &attr)) {
        return false;
    }
    listener_ = std::make_unique<ReaderListener>(
        std::bind(&Manager::OnRemoteChange, this, std::placeholders::_1));
    reader_history_ = std::make_unique<ReaderHistory>(attr.hatt);
    reader_ = RTPSDomain::createRTPSReader(
        participant, attr.ratt, reader_history_.get(), listener_.get());
    return reader_ && participant->registerReader(reader_, attr.Tatt, attr.Rqos);
}

bool Manager::CreateWriter(RtpsParticipant* participant) {
    return writer_.Open(participant, channel_name_, QosProfileConf::QOS_PROFILE_TOPO_CHANGE);
}

bool Manager::NeedPublish(const ChangeMsg& msg) const {
  (void)msg;
  return true;
}


void Manager::OnRemoteChange(const std::string& str_msg) {
    if (is_shutdown_.load() || str_msg.empty()) {
        return;
    }

    ChangeMsg msg;
    serialize::DataStream ds(str_msg);
    const bool legacy = !ds.read(msg);
    // Remote RTPS DATA submessages can include up to three zero padding
    // bytes. Check only bytes beyond the decoded fields, never trim the ID.
    const size_t padding = ds.remaining();
    if (padding && (padding > 3 || str_msg.size() % 4 != 0 ||
                    str_msg.find_first_not_of('\0', str_msg.size() - padding) != std::string::npos)) {
        return;
    }
    if (legacy) {
        // Only a full, top-level old-format packet can omit the final ID.
        serialize::DataStream prefix(str_msg.data(), str_msg.size() - padding);
        prefix.write(uint64_t{0});
        if (!prefix.read(msg) || prefix.remaining() != 0 ||
            msg.role_attr.transport_mode != RTPS) {
            return;
        }
    }
    if (msg.change_type != change_type_ ||
        (msg.operate_type != OPT_JOIN && msg.operate_type != OPT_LEAVE) ||
        msg.role_type < ROLE_NODE || msg.role_type > ROLE_PARTICIPANT ||
        !(allowed_role_ & (1 << msg.role_type)) || IsFromSameProcess(msg)) {
        return;
    }

    auto& attr = msg.role_attr;
    if (msg.change_type == CHANGE_CHANNEL && !attr.channel_name.empty()) {
        const auto id = common::GlobalData::RegisterChannel(attr.channel_name);
        if (legacy) {
            attr.channel_id = id;
        } else if (attr.channel_id != id) {
            return;
        }
    }
    if (Check(attr)) {
        Dispose(msg);
    }
}


//填充msg
void Manager::Convert(const RoleAttributes& attr, RoleType role, OperateType opt,
               ChangeMsg* msg){
    
    msg->timestamp = cmw::Time::Now().ToNanosecond();  //时间戳为ns
    msg->change_type = change_type_;
    msg->operate_type = opt;
    msg->role_type = role;

    msg->role_attr = attr;
    msg->role_attr.transport_mode = attr.DiscoveryMode();

    if(msg->role_attr.host_name.empty()){
        msg->role_attr.host_name = host_name_;
    }
    if(!msg->role_attr.process_id){
        msg->role_attr.process_id = process_id_;
    }       
}

//槽函数通知执行回调
void Manager::Notify(const ChangeMsg& msg) { signal_(msg); }

//判断是否是同一进程
bool Manager::IsFromSameProcess(const ChangeMsg& msg){
    auto& host_name = msg.role_attr.host_name;
    int process_id = msg.role_attr.process_id;

    if (process_id != process_id_ || host_name != host_name_) {
        return false;
    }
    return true;
}


bool Manager::Write(const ChangeMsg& msg) {
    serialize::DataStream stream;
    stream << msg;
    std::lock_guard<std::mutex> lg(lock_);
    return is_discovery_started_.load() && writer_.Write(stream.data(), stream.ByteSize());
}

}
}
}
