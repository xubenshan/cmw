#include <cerrno>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <poll.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/discovery/topology_manager.h>
#include <cmw/init.h>

namespace {

using namespace std::chrono_literals;
using namespace hnu::cmw::config;
using hnu::cmw::common::GlobalData;
using hnu::cmw::discovery::ChannelManager;
using hnu::cmw::discovery::FlowDirection;
using hnu::cmw::discovery::TopologyManager;
using hnu::cmw::serialize::DataStream;

RoleAttributes Writer(const std::string& channel, int pid) {
    RoleAttributes attr;
    attr.host_name = GlobalData::Instance()->HostName();
    attr.host_ip = GlobalData::Instance()->HostIp();
    attr.process_id = pid;
    attr.channel_name = channel;
    attr.channel_id = GlobalData::RegisterChannel(channel);
    attr.node_name = "topology_writer_" + std::to_string(pid);
    attr.node_id = GlobalData::RegisterNode(attr.node_name);
    attr.id = 0x123456789abcdef0ULL;
    attr.message_type = "cmw.test.LaserScan";
    return attr;
}

std::string Encode(const ChangeMsg& msg) {
    DataStream ds;
    ds << msg;
    return std::string(ds.data(), ds.size());
}

// Reproduce both older wire formats independently of the current field list.
std::string EncodeLegacy(const ChangeMsg& msg, bool with_channel_id = false) {
    DataStream ds;
    const char custom = DataStream::CUSTOM;
    ds.write(&custom, 1);
    ds.write_args(msg.timestamp, msg.change_type, msg.operate_type, msg.role_type);
    ds.write(&custom, 1);
    const auto& a = msg.role_attr;
    ds.write_args(a.host_name, a.host_ip, a.process_id, a.channel_name,
                  a.qos_profile, a.id, a.node_name, a.node_id, a.message_type);
    if (with_channel_id) ds.write(a.channel_id);
    return std::string(ds.data(), ds.size());
}

class TestChannelManager : public ChannelManager {
 public:
    using Manager::OnRemoteChange;

    void ParticipantLeft(const RoleAttributes& attr) {
        // Simulate DDS participant loss without starting real discovery.
        is_discovery_started_ = true;
        static_cast<Manager&>(*this).OnTopoModuleLeave(attr.host_name, attr.process_id);
        is_discovery_started_ = false;
    }
};

bool TestSerialization() {
    RoleAttributes defaults;
    if (defaults.process_id || defaults.channel_id || defaults.id || defaults.node_id ||
        defaults.transport_mode != MODE_DEFAULT) {
        return false;
    }
    ChangeMsg msg;
    msg.timestamp = 42;
    msg.change_type = CHANGE_CHANNEL;
    msg.operate_type = OPT_JOIN;
    msg.role_type = ROLE_WRITER;
    msg.role_attr = Writer("/cmw/test/roundtrip", getpid() + 1);

    const auto bytes = EncodeLegacy(msg, true);
    const auto legacy = EncodeLegacy(msg);
    DataStream ds(bytes);
    ChangeMsg result;
    if (Encode(msg) != bytes || !ds.read(result) || result.role_attr.transport_mode != RTPS ||
        ds.remaining() != 0 || result.role_attr.channel_id != msg.role_attr.channel_id ||
        result.role_attr.id != msg.role_attr.id || Encode(result) != bytes) {
        std::cerr << "channel attributes did not round-trip\n";
        return false;
    }

    int events = 0;
    OptionalMode announced = MODE_DEFAULT;
    TestChannelManager manager;
    manager.AddChangeListener([&](const ChangeMsg& change) {
        ++events;
        announced = change.role_attr.transport_mode;
    });
    manager.OnRemoteChange("");
    manager.OnRemoteChange(bytes.substr(0, bytes.size() - 1));
    manager.OnRemoteChange(legacy.substr(0, legacy.size() - 1));
    manager.OnRemoteChange(bytes + 'x');
    manager.OnRemoteChange(bytes + std::string(4, '\0'));
    auto invalid = msg;
    ++invalid.role_attr.channel_id;
    manager.OnRemoteChange(Encode(invalid));
    invalid = msg;
    invalid.change_type = CHANGE_NODE;
    manager.OnRemoteChange(Encode(invalid));
    invalid = msg;
    invalid.role_type = ROLE_NODE;
    manager.OnRemoteChange(Encode(invalid));
    invalid = msg;
    invalid.operate_type = static_cast<OperateType>(-1);
    manager.OnRemoteChange(Encode(invalid));
    invalid = msg;
    for (auto mode : {HYBRID, INTRA, static_cast<OptionalMode>(-1)}) {
        invalid.role_attr.transport_mode = mode;
        manager.OnRemoteChange(Encode(invalid));
        if (manager.Join(invalid.role_attr, ROLE_WRITER, false)) return false;
    }
    if (events != 0) {
        std::cerr << "accepted a malformed topology update\n";
        return false;
    }

    auto padded = [](std::string data) {
        data.append((4 - data.size() % 4) % 4, '\0');
        return data;
    };
    // Vary the last string's length to exercise all four RTPS alignments.
    for (int length = 0; length < 4; ++length) {
        msg.role_attr.message_type.assign(length, 'T');
        msg.operate_type = OPT_JOIN;
        manager.OnRemoteChange(padded(EncodeLegacy(msg)));
        if (events != 2 * length + 1 || announced != RTPS ||
            !manager.HasWriter(msg.role_attr.channel_name)) {
            std::cerr << "could not discover a legacy writer\n";
            return false;
        }
        msg.operate_type = OPT_LEAVE;
        manager.OnRemoteChange(padded(EncodeLegacy(msg, true)));
        if (events != 2 * length + 2 || announced != RTPS ||
            manager.HasWriter(msg.role_attr.channel_name)) {
            return false;
        }
    }
    for (auto mode : {SHM, SHM_ZERO_COPY}) {
        msg.role_attr.transport_mode = mode;
        msg.operate_type = OPT_JOIN;
        const auto extended = Encode(msg);
        DataStream input(extended);
        if (!input.read(result) || input.remaining() != 0 ||
            result.role_attr.transport_mode != mode || Encode(result) != extended) {
            return false;
        }
        const int before = events;
        for (size_t length = 0; length < extended.size(); ++length) {
            manager.OnRemoteChange(extended.substr(0, length));
        }
        manager.OnRemoteChange(extended + 'x');
        manager.OnRemoteChange(extended + std::string(4, '\0'));
        if (events != before) {
            std::cerr << "accepted a malformed SHM topology update\n";
            return false;
        }
        manager.OnRemoteChange(padded(extended));
        if (events != before + 1 || announced != mode ||
            !manager.HasWriter(msg.role_attr.channel_name)) return false;
        msg.operate_type = OPT_LEAVE;
        manager.OnRemoteChange(padded(Encode(msg)));
        if (events != before + 2 || announced != mode ||
            manager.HasWriter(msg.role_attr.channel_name)) return false;
    }
    return true;
}

bool TestMatching() {
    TestChannelManager manager;
    auto endpoint = Writer("/cmw/test/matching", getpid() + 1);
    auto add = [&](const RoleAttributes& attr) {
        return manager.Join(attr, ROLE_WRITER, false) && manager.Join(attr, ROLE_READER, false);
    };
    auto remote = endpoint;
    remote.host_name += "_remote";
    remote.host_ip = "192.0.2.1";
    if (!add(remote)) return false;  // MODE_DEFAULT is reachable via RTPS.
    for (auto mode : {SHM, SHM_ZERO_COPY}) {
        endpoint.transport_mode = mode;
        if (!add(endpoint)) return false;
        auto other = endpoint;
        other.host_name += "_remote";
        if (!add(other)) return false;
        other = endpoint;
        other.host_ip += "_remote";
        if (!add(other)) return false;
    }
    ChannelManager::RoleAttrVec writers, readers;
    manager.GetWritersOfChannel(endpoint.channel_name, &writers);
    manager.GetReadersOfChannel(endpoint.channel_name, &readers);
    if (writers.size() != 7 || readers.size() != 7) return false;
    for (auto mode : {MODE_DEFAULT, RTPS, SHM, SHM_ZERO_COPY}) {
        endpoint.transport_mode = mode;
        const auto expected = mode == MODE_DEFAULT ? RTPS : mode;
        writers.clear();
        readers.clear();
        manager.GetMatchingWriters(endpoint, &writers);
        manager.GetMatchingReaders(endpoint, &readers);
        if (writers.size() != 1 || readers.size() != 1 ||
            writers.front().transport_mode != expected || readers.front().transport_mode != expected ||
            writers.front().id != endpoint.id || readers.front().id != endpoint.id) {
            std::cerr << "incorrect transport or host matching\n";
            return false;
        }
    }
    // A LEAVE must not erase another mode even if all endpoint IDs coincide.
    ChangeMsg leave;
    leave.change_type = CHANGE_CHANNEL;
    leave.operate_type = OPT_LEAVE;
    leave.role_type = ROLE_WRITER;
    leave.role_attr = endpoint;
    leave.role_attr.transport_mode = SHM;
    manager.OnRemoteChange(Encode(leave));
    writers.clear();
    manager.GetMatchingWriters(leave.role_attr, &writers);
    if (!writers.empty()) return false;
    manager.GetWritersOfChannel(endpoint.channel_name, &writers);
    if (writers.size() != 6) return false;
    writers.clear();
    endpoint.transport_mode = SHM_ZERO_COPY;
    manager.GetMatchingWriters(endpoint, &writers);
    return writers.size() == 1 && writers.front().transport_mode == SHM_ZERO_COPY;
}

bool TestNodeFlow() {
    for (auto mode : {RTPS, SHM, SHM_ZERO_COPY}) {
        TestChannelManager manager;
        auto writer = Writer("/cmw/test/flow", getpid() + 1);
        auto reader = Writer(writer.channel_name, getpid() + 2);
        writer.transport_mode = reader.transport_mode = mode;
        const auto& src = writer.node_name;
        const auto& dst = reader.node_name;
        auto flow = [&](bool connected) {
            ChannelManager::RoleAttrVec upstream, downstream;
            manager.GetUpstreamOfNode(dst, &upstream);
            manager.GetDownstreamOfNode(src, &downstream);
            const auto forward = manager.GetFlowDirection(src, dst);
            const auto reverse = manager.GetFlowDirection(dst, src);
            if (!connected) {
                return upstream.empty() && downstream.empty() &&
                       forward == FlowDirection::UNREACHABLE && reverse == FlowDirection::UNREACHABLE;
            }
            return upstream.size() == 1 && upstream.front().node_name == src &&
                   downstream.size() == 1 && downstream.front().node_name == dst &&
                   forward == FlowDirection::UPSTREAM && reverse == FlowDirection::DOWNSTREAM;
        };

        auto other = reader;
        other.transport_mode = mode == SHM ? SHM_ZERO_COPY : SHM;
        if (!manager.Join(writer, ROLE_WRITER, false) ||
            !manager.Join(other, ROLE_READER, false) || !flow(false)) return false;
        if (mode == RTPS) {
            reader.host_name += "_remote";
            reader.host_ip += "_remote";
        } else {
            auto remote = reader;
            remote.host_name += "_remote";
            if (!manager.Join(remote, ROLE_READER, false) || !flow(false)) return false;
            remote = reader;
            remote.host_ip += "_remote";
            if (!manager.Join(remote, ROLE_READER, false) || !flow(false)) return false;
        }
        if (!manager.Join(reader, ROLE_READER, false) || !flow(true)) return false;
        auto second = reader;
        ++second.id;
        if (!manager.Join(second, ROLE_READER, false) || !flow(true)) return false;

        ChangeMsg leave;
        leave.change_type = CHANGE_CHANNEL;
        leave.operate_type = OPT_LEAVE;
        leave.role_type = ROLE_READER;
        leave.role_attr = reader;
        manager.OnRemoteChange(Encode(leave));
        if (!flow(true)) return false;  // The second reader still uses this edge.
        leave.role_attr = second;
        manager.OnRemoteChange(Encode(leave));
        if (!flow(false)) return false;  // Only incompatible readers remain.

        auto another_writer = writer;
        another_writer.transport_mode = other.transport_mode;
        if (!manager.Join(another_writer, ROLE_WRITER, false) || !flow(true)) return false;
        manager.ParticipantLeft(writer);
        if (!flow(false) || manager.HasWriter(writer.channel_name) ||
            !manager.HasReader(reader.channel_name)) return false;
    }
    return true;
}

bool SendAck(int fd, char value) {
    return send(fd, &value, 1, MSG_NOSIGNAL) == 1;
}

bool WaitForAck(int fd, char expected, int timeout_ms = 4000) {
    pollfd peer{fd, POLLIN, 0};
    char value = 0;
    return poll(&peer, 1, timeout_ms) > 0 && recv(fd, &value, 1, 0) == 1 &&
           value == expected;
}

template <typename Predicate>
bool WaitUntil(Predicate ready) {
    const auto deadline = std::chrono::steady_clock::now() + 4s;
    while (!ready()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(10ms);
    }
    return true;
}

bool Announce(int fd, const std::string& channel) {
    auto manager = TopologyManager::Instance()->channel_manager();
    auto probe = Writer(channel + "/probe", getpid());
    probe.node_name += "_probe";
    probe.node_id = GlobalData::RegisterNode(probe.node_name);
    // Only the separate discovery probe may be retried before DDS matching.
    if (!manager || !WaitUntil([&] {
            return manager->Join(probe, ROLE_WRITER) && WaitForAck(fd, 'R', 100);
        }) || !manager->Leave(probe, ROLE_WRITER)) {
        return false;
    }
    auto writer = Writer(channel, getpid());
    for (auto mode : {RTPS, SHM, SHM_ZERO_COPY}) {
        writer.transport_mode = mode;
        if (!manager->Join(writer, ROLE_WRITER) || !WaitForAck(fd, 'J') ||
            !manager->Leave(writer, ROLE_WRITER) || !WaitForAck(fd, 'L')) return false;
    }
    return true;
}

bool ObserveWriter(int fd, ChannelManager& manager, const RoleAttributes& expected) {
    const auto& channel = expected.channel_name;
    if (!WaitUntil([&] { return manager.HasWriter(channel); })) {
        std::cerr << "remote JOIN not observed\n";
        return false;
    }
    std::vector<RoleAttributes> writers;
    manager.GetWritersOfChannel(channel, &writers);
    if (writers.size() != 1 || writers.front().channel_id != expected.channel_id ||
        writers.front().transport_mode != expected.transport_mode ||
        writers.front().process_id != expected.process_id || writers.front().id != expected.id ||
        writers.front().node_name != expected.node_name ||
        writers.front().message_type != expected.message_type || !SendAck(fd, 'J')) {
        std::cerr << "incorrect remote writer metadata\n";
        return false;
    }
    // Keep the child alive until both indexes reflect the explicit LEAVE.
    if (!WaitUntil([&] { return !manager.HasWriter(channel); })) {
        std::cerr << "remote LEAVE not observed\n";
        return false;
    }
    writers.clear();
    manager.GetWritersOfNode(expected.node_name, &writers);
    return writers.empty() && SendAck(fd, 'L');
}

bool Observe(int fd, const std::string& channel, int child) {
    auto manager = TopologyManager::Instance()->channel_manager();
    if (!manager || !WaitUntil([&] { return manager->HasWriter(channel + "/probe"); }) ||
        !SendAck(fd, 'R')) return false;
    auto expected = Writer(channel, child);
    for (auto mode : {RTPS, SHM, SHM_ZERO_COPY}) {
        expected.transport_mode = mode;
        if (!ObserveWriter(fd, *manager, expected)) return false;
    }
    return true;
}

bool TestProcess() {
    // Long role metadata exercises discovery payloads larger than 255 bytes.
    const auto channel = "/cmw/test/" + std::to_string(getpid()) + "/" +
                         std::string(130, 'x');
    int sockets[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) != 0) {
        return false;
    }
    // Fork before starting DDS. Only acknowledgments use the socket pair.
    const pid_t child = fork();
    if (child < 0) {
        close(sockets[0]);
        close(sockets[1]);
        return false;
    }
    if (child == 0) {
        close(sockets[0]);
        const bool ok = hnu::cmw::Init("cmw_topology_sender") &&
                        Announce(sockets[1], channel);
        close(sockets[1]);
        hnu::cmw::Clear();
        _exit(ok ? 0 : 1);
    }
    close(sockets[1]);
    const bool ok = hnu::cmw::Init("cmw_topology_observer") &&
                    Observe(sockets[0], channel, child);
    close(sockets[0]);
    int status = 0;
    pid_t waited;
    do {
        waited = waitpid(child, &status, 0);
    } while (waited < 0 && errno == EINTR);
    return ok && waited == child && WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

}  // namespace

int main(int argc, char** argv) {
    const std::string mode = argc == 2 ? argv[1] : "";
    bool ok = false;
    if (mode == "serialization") {
        ok = hnu::cmw::Init("cmw_topology_serialization") && TestSerialization() &&
             TestMatching() && TestNodeFlow();
    } else if (mode == "process") {
        ok = TestProcess();
    } else {
        std::cerr << "usage: topology_test <serialization|process>\n";
        return 2;
    }
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
