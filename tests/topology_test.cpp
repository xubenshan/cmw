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

// Reproduce the previous wire format independently of the current field list.
std::string EncodeLegacy(const ChangeMsg& msg) {
    DataStream ds;
    const char custom = DataStream::CUSTOM;
    ds.write(&custom, 1);
    ds.write_args(msg.timestamp, msg.change_type, msg.operate_type, msg.role_type);
    ds.write(&custom, 1);
    const auto& a = msg.role_attr;
    ds.write_args(a.host_name, a.host_ip, a.process_id, a.channel_name,
                  a.qos_profile, a.id, a.node_name, a.node_id, a.message_type);
    return std::string(ds.data(), ds.size());
}

class TestChannelManager : public ChannelManager {
 public:
    using Manager::OnRemoteChange;
};

bool TestSerialization() {
    RoleAttributes defaults;
    if (defaults.process_id || defaults.channel_id || defaults.id || defaults.node_id) {
        return false;
    }
    ChangeMsg msg;
    msg.timestamp = 42;
    msg.change_type = CHANGE_CHANNEL;
    msg.operate_type = OPT_JOIN;
    msg.role_type = ROLE_WRITER;
    msg.role_attr = Writer("/cmw/test/roundtrip", getpid() + 1);

    const auto bytes = Encode(msg);
    const auto legacy = EncodeLegacy(msg);
    DataStream ds(bytes);
    ChangeMsg result;
    if (bytes.compare(0, legacy.size(), legacy) != 0 || !ds.read(result) ||
        ds.remaining() != 0 || result.role_attr.channel_id != msg.role_attr.channel_id ||
        result.role_attr.id != msg.role_attr.id || Encode(result) != bytes) {
        std::cerr << "channel attributes did not round-trip\n";
        return false;
    }

    int events = 0;
    TestChannelManager manager;
    manager.AddChangeListener([&](const ChangeMsg&) { ++events; });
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
        if (events != 2 * length + 1 || !manager.HasWriter(msg.role_attr.channel_name)) {
            std::cerr << "could not discover a legacy writer\n";
            return false;
        }
        msg.operate_type = OPT_LEAVE;
        manager.OnRemoteChange(padded(Encode(msg)));
        if (events != 2 * length + 2 || manager.HasWriter(msg.role_attr.channel_name)) {
            return false;
        }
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
    const auto writer = Writer(channel, getpid());
    return manager->Join(writer, ROLE_WRITER) && WaitForAck(fd, 'J') &&
           manager->Leave(writer, ROLE_WRITER) && WaitForAck(fd, 'L');
}

bool Observe(int fd, const std::string& channel, int child) {
    auto manager = TopologyManager::Instance()->channel_manager();
    const auto expected = Writer(channel, child);
    if (!manager || !WaitUntil([&] { return manager->HasWriter(channel + "/probe"); }) ||
        !SendAck(fd, 'R') || !WaitUntil([&] { return manager->HasWriter(channel); })) {
        std::cerr << "remote JOIN not observed\n";
        return false;
    }
    std::vector<RoleAttributes> writers;
    manager->GetWritersOfChannel(channel, &writers);
    if (writers.size() != 1 || writers.front().channel_id != expected.channel_id ||
        writers.front().process_id != child || writers.front().id != expected.id ||
        writers.front().node_name != expected.node_name ||
        writers.front().message_type != expected.message_type || !SendAck(fd, 'J')) {
        std::cerr << "incorrect remote writer metadata\n";
        return false;
    }
    // Keep the child alive until both indexes reflect the explicit LEAVE.
    if (!WaitUntil([&] { return !manager->HasWriter(channel); })) {
        std::cerr << "remote LEAVE not observed\n";
        return false;
    }
    writers.clear();
    manager->GetWritersOfNode(expected.node_name, &writers);
    return writers.empty() && SendAck(fd, 'L');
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
        ok = hnu::cmw::Init("cmw_topology_serialization") && TestSerialization();
    } else if (mode == "process") {
        ok = TestProcess();
    } else {
        std::cerr << "usage: topology_test <serialization|process>\n";
        return 2;
    }
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
