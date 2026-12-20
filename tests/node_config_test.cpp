#include <cerrno>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <string>

#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/config/conf_parse.h>
#include <cmw/init.h>

namespace {
using namespace hnu::cmw::config;
using hnu::cmw::common::GlobalData;

bool Write(const std::string& path, const std::string& contents) {
    std::ofstream file(path);
    file << contents;
    file.close();
    return file.good();
}

// Each process gets its own GlobalData singleton and initialization state.
bool CheckInit(const std::string& root, bool valid, OptionalMode expected = RTPS,
               const char* address = nullptr) {
    const auto child = fork();
    if (child < 0) return false;
    if (!child) {
        if (chdir(root.c_str()) || setenv("CMW_PATH", root.c_str(), 1)) _exit(1);
        if (address ? setenv("CMW_IP", address, 1) : unsetenv("CMW_IP")) _exit(1);
        const auto name = root + "/config_test";
        const bool initialized = hnu::cmw::Init(name.c_str());
        auto* data = GlobalData::Instance();
        bool ok = initialized == valid && hnu::cmw::OK() == valid &&
                  data && data->ConfigValid() == valid;
        if (ok && valid) {
            // The temporary launch directory has no proc/ and the log name differs
            // from the executable. Address selection must not depend on NIC order.
            ok = data->ProcessGroup() == "cmw_test_node_config_" + std::to_string(getpid()) &&
                 data->Config().transport_conf.Resolve("/other") == expected &&
                 data->HostIp() == (address ? address : "127.0.0.1");
            data->SetProcessGroup("custom_group");
            ok = ok && data->ProcessGroup() == "custom_group";
        }
        if (ok && !valid) ok = !hnu::cmw::Init(name.c_str());
        if (initialized) hnu::cmw::Clear();
        _exit(ok ? 0 : 1);
    }
    int status = 0;
    pid_t waited;
    do {
        waited = waitpid(child, &status, 0);
    } while (waited < 0 && errno == EINTR);
    return waited == child && WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

bool TestConfig(const std::string& root, const std::string& path) {
    // No cmw.pb.conf yet. A non-local address here checks parsing only.
    if (!CheckInit(root, true) || !CheckInit(root, true, RTPS, "127.0.0.1") ||
        !CheckInit(root, true, RTPS, "127.0.0.2") ||
        !CheckInit(root, true, RTPS, "192.0.2.123") ||
        !CheckInit(root, false, RTPS, "") || !CheckInit(root, false, RTPS, "not-an-ip") ||
        !CheckInit(root, false, RTPS, "255.0.0.300")) return false;
    CmwConfig config{};
    auto load = [&](const char* text) {
        return Write(path, text) && GetCmwConfFromFile(path, &config);
    };
    const auto& modes = config.transport_conf;
    if (!load(R"({"scheduler_conf":{"routine_num":10}})") ||
        config.scheduler_conf.routine_num != 10 || config.scheduler_conf.async_queue_capacity != 1000 ||
        modes.Resolve("/other") != RTPS) return false;
    if (!load(R"({"transport_conf":{"default_mode":"SHM_ZERO_COPY"}})") ||
        modes.Resolve("/other") != SHM_ZERO_COPY) return false;
    if (!load(R"({"transport_conf":{"default_mode":"SHM",
                 "channel_modes":{"/camera":"SHM_ZERO_COPY","/cmd":"RTPS","/scan":"SHM"}}})") ||
        modes.Resolve("/other") != SHM || modes.Resolve("/camera") != SHM_ZERO_COPY ||
        modes.Resolve("/cmd") != RTPS || modes.Resolve("/scan") != SHM ||
        modes.Resolve("/camera", RTPS) != RTPS || modes.Resolve("/cmd", SHM) != SHM ||
        !CheckInit(root, true, SHM)) return false;

    for (const auto* bad : {
             "{", "[]", "{} trailing", R"({"transport_conf":null})",
             R"({"scheduler_conf":{"async_queue_capacity":0}})",
             R"({"scheduler_conf":{"async_queue_capacity":-1}})",
             R"({"scheduler_conf":{"async_queue_capacity":1.5}})",
             R"({"scheduler_conf":{"async_queue_capacity":4294967296}})",
             R"({"transport_conf":{"default_mod":"SHM"}})",
             R"({"transport_conf":{"default_mode":2}})",
             R"({"transport_conf":{"default_mode":"INTRA"}})",
             R"({"transport_conf":{"default_mode":"MODE_DEFAULT"}})",
             R"({"transport_conf":{"channel_modes":[]}})",
             R"({"transport_conf":{"channel_modes":{"":"SHM"}}})",
             R"({"transport_conf":{"channel_modes":{"/bad":false}}})",
             R"({"transport_conf":{"channel_modes":{"/bad":"UNKNOWN"}}})"}) {
        if (!Write(path, bad) || GetCmwConfFromFile(path, &config) ||
            modes.Resolve("/other") != SHM || modes.Resolve("/camera") != SHM_ZERO_COPY) {
            std::cerr << "invalid configuration accepted or previous values lost: " << bad << '\n';
            return false;
        }
    }
    if (!CheckInit(root, false)) return false;
    if (!load(R"({"transport_conf":{"default_mode":"RTPS"}})") ||
        modes.Resolve("/other") != RTPS || !modes.channel_modes.empty()) return false;
    // A broken config symlink is unreadable even when the test runs as root.
    return unlink(path.c_str()) == 0 && symlink("missing.conf", path.c_str()) == 0 &&
           CheckInit(root, false);
}
}  // namespace

int main() {
    char root[] = "/tmp/cmw_node_config_XXXXXX";
    if (!mkdtemp(root)) return 1;
    const auto dir = std::string(root) + "/conf";
    const auto path = dir + "/cmw.pb.conf";
    const bool ok = mkdir(dir.c_str(), 0700) == 0 && TestConfig(root, path);
    unlink(path.c_str());
    unlink((std::string(root) + "/config_test.log").c_str());
    rmdir(dir.c_str());
    rmdir(root);
    if (!ok) std::cerr << "node configuration test failed\n";
    return ok ? 0 : 1;
}
