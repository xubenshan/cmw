#ifndef CMW_BENCHMARK_TRANSPORT_CONTROL_H_
#define CMW_BENCHMARK_TRANSPORT_CONTROL_H_

#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>
#include <system_error>

#include "transport_options.h"

namespace cmw_bench {

// The control connection carries configuration, barriers and resource counters.
// Measured payloads and discovery probes always travel through CMW.
class Control {
 public:
    explicit Control(int fd) : fd_(fd) {
        if (fd < 0) {
            throw std::system_error(errno, std::generic_category(), "control socket");
        }
    }
    ~Control() { Close(); }
    Control(const Control&) = delete;
    Control& operator=(const Control&) = delete;

    void Close() {
        if (fd_ >= 0) {
            close(fd_);
            fd_ = -1;
        }
    }

    bool Wait(int timeout_ms, short events = POLLIN) const {
        pollfd pfd{fd_, events, 0};
        int result;
        do {
            result = poll(&pfd, 1, timeout_ms);
        } while (result < 0 && errno == EINTR);
        if (result < 0 || (result && !(pfd.revents & events))) {
            throw std::runtime_error("benchmark peer disconnected");
        }
        return result > 0;
    }

    void Send(std::string line) const {
        line.push_back('\n');
        size_t pos = 0;
        while (pos < line.size()) {
            if (!Wait(5000, POLLOUT)) {
                throw std::runtime_error("control send timed out");
            }
            const auto n = send(fd_, line.data() + pos, line.size() - pos, MSG_NOSIGNAL);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::runtime_error("control send failed");
            pos += static_cast<size_t>(n);
        }
    }

    std::string Read(int timeout_ms = 15000) {
        using namespace std::chrono;
        const auto deadline = steady_clock::now() + milliseconds(timeout_ms);
        while (true) {
            const auto end = pending_.find('\n');
            if (end != std::string::npos && end < 256) {
                const auto line = pending_.substr(0, end);
                pending_.erase(0, end + 1);
                return line;
            }
            if (pending_.size() >= 256) throw std::runtime_error("oversized control message");
            const auto left = duration_cast<milliseconds>(deadline - steady_clock::now()).count();
            if (left <= 0 || !Wait(static_cast<int>(left))) {
                throw std::runtime_error("timed out waiting for benchmark peer");
            }
            char buffer[256];
            const auto n = recv(fd_, buffer, sizeof(buffer), 0);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::runtime_error("benchmark peer closed the connection");
            pending_.append(buffer, static_cast<size_t>(n));
        }
    }

    // One-shot IPv4 control connection, only used with an explicit remote role.
    static int Remote(const Options& opt) {
        const bool listening = !opt.listen.empty();
        const auto& address = listening ? opt.listen : opt.connect;
        const auto colon = address.find(':');
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        if (colon == std::string::npos ||
            inet_pton(AF_INET, address.substr(0, colon).c_str(), &addr.sin_addr) != 1) {
            throw std::invalid_argument("expected IPv4:port");
        }
        addr.sin_port = htons(Number(address.substr(colon + 1), listening ? 0 : 1, 65535));
        Control socket_fd(socket(AF_INET, SOCK_STREAM, 0));
        const int fd = socket_fd.fd_;
        auto* endpoint = reinterpret_cast<sockaddr*>(&addr);
        if (listening) {
            const int reuse = 1;
            setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
            if (bind(fd, endpoint, sizeof(addr)) != 0 || listen(fd, 1) != 0) {
                throw std::system_error(errno, std::generic_category(), "control listen");
            }
            socklen_t size = sizeof(addr);
            if (getsockname(fd, endpoint, &size) != 0) {
                throw std::system_error(errno, std::generic_category(), "control address");
            }
            std::cerr << "waiting for publisher on " << address.substr(0, colon + 1)
                      << ntohs(addr.sin_port) << std::endl;
            if (!socket_fd.Wait(30000)) throw std::runtime_error("control accept timeout");
            return accept(fd, nullptr, nullptr);
        }
        if (fcntl(fd, F_SETFL, O_NONBLOCK) < 0 ||
            (connect(fd, endpoint, sizeof(addr)) < 0 && errno != EINPROGRESS)) {
            throw std::system_error(errno, std::generic_category(), "control connect");
        }
        int err = 0;
        socklen_t length = sizeof(err);
        if (!socket_fd.Wait(10000, POLLOUT) ||
            getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &length) != 0 || err ||
            fcntl(fd, F_SETFL, 0) < 0) {
            throw std::runtime_error("control connection failed");
        }
        socket_fd.fd_ = -1;
        return fd;
    }

 private:
    int fd_;
    std::string pending_;
};

}  // namespace cmw_bench
#endif
