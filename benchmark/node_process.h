#ifndef CMW_BENCHMARK_NODE_PROCESS_H_
#define CMW_BENCHMARK_NODE_PROCESS_H_

#include <signal.h>
#include <sys/wait.h>

#include <thread>

#include <cmw/init.h>

#include "transport_control.h"
#include "transport_resources.h"

namespace cmw_bench {

template <typename Settings>
bool RunNodePeer(Control& peer, const char* name, const Settings& settings,
                 bool (*run)(const Settings&, Control&)) {
    using namespace hnu::cmw;
    bool ok = false;
    try {
        if (!Init(name)) throw std::runtime_error("CMW initialization failed");
        logger::Logger::Instance()->level(logger::Logger::LOG_ERROR);
        ok = run(settings, peer);
    } catch (const std::exception& e) {
        std::cerr << name << ": " << e.what() << '\n';
    }
    peer.Close();
    Clear();
    return ok;
}

// Only the control channel is inherited. Both peers create their own Node
// endpoints and shared-memory mappings after fork.
template <typename Settings>
bool RunNodeProcesses(const Settings& s, bool (*send)(const Settings&, Control&),
                      bool (*receive)(const Settings&, Control&)) {
    int fd[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, fd) != 0)
        throw std::system_error(errno, std::generic_category(), "socketpair");
    Control parent(fd[0]), sender(fd[1]);
    const pid_t child = fork();  // before all CMW initialization and threads
    if (child < 0) throw std::system_error(errno, std::generic_category(), "fork");
    if (!child) {
        parent.Close();
        _exit(RunNodePeer(sender, "node_bench_tx", s, send) ? 0 : 1);
    }
    sender.Close();
    const bool ok = RunNodePeer(parent, "node_bench_rx", s, receive);
    const auto end = Clock::now() + std::chrono::seconds(5);
    while (Clock::now() < end) {
        int status = 0;
        const auto result = waitpid(child, &status, WNOHANG);
        if (result == child) return ok && WIFEXITED(status) && WEXITSTATUS(status) == 0;
        if (result < 0 && errno != EINTR) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    kill(child, SIGKILL);
    while (waitpid(child, nullptr, 0) < 0 && errno == EINTR) {}
    return false;
}

}  // namespace cmw_bench

#endif
