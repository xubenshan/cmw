#include <cerrno>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>
#include <cmw/transport/transport.h>

namespace {

using hnu::cmw::Clear;
using hnu::cmw::Init;
using hnu::cmw::common::GlobalData;
using hnu::cmw::config::OptionalMode;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::serialize::DataStream;
using hnu::cmw::serialize::Serializable;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::Transport;

using Sizes = std::vector<size_t>;
constexpr int kEarlyExit = 23;
constexpr uint8_t kReady = 255;
constexpr uint8_t kResume = 254;

struct TransportMessage : public Serializable {
    uint64_t sequence = 0;
    std::string payload;

    SERIALIZE(sequence, payload)
};

std::string Payload(uint64_t sequence, const Sizes& sizes) {
    if (sequence == 0) {
        return "probe";
    }
    std::string payload(sizes.at(sequence - 1), static_cast<char>('a' + sequence));
    payload[payload.size() / 2] = '\0';
    return payload;
}

RoleAttributes MakeAttributes(const std::string& channel, const std::string& scenario) {
    RoleAttributes attr{};
    if (scenario == "best-effort") {
        attr.qos_profile.reliability = hnu::cmw::config::RELIABILITY_BEST_EFFORT;
    } else if (scenario == "backpressure") {
        attr.qos_profile.depth = 1;
    }
    attr.channel_name = channel;
    attr.channel_id = GlobalData::RegisterChannel(channel);
    attr.host_ip = GlobalData::Instance()->HostIp();
    attr.host_name = GlobalData::Instance()->HostName();
    attr.process_id = GlobalData::Instance()->ProcessId();
    attr.node_name = "transport_process_test";
    attr.node_id = GlobalData::RegisterNode(attr.node_name);
    return attr;
}

// Only control bytes travel over this socket. All data must go through CMW.
bool Acknowledge(int fd, uint8_t sequence) {
    return send(fd, &sequence, 1, MSG_NOSIGNAL) == 1;
}

int WaitForAck(int fd, int timeout_ms) {
    pollfd ack{fd, POLLIN, 0};
    const int result = poll(&ack, 1, timeout_ms);
    if (result == 0) {
        return -ETIMEDOUT;
    }
    uint8_t value = 0;
    return result > 0 && recv(fd, &value, 1, 0) == 1 ? value : -1;
}

int ChildSend(int fd, OptionalMode mode, const std::string& channel,
              const std::string& scenario, const Sizes& sizes) {
    if (WaitForAck(fd, 5000) != kReady) {
        return 2;
    }
    if (scenario == "timeout") {
        // Stall before opening any shared memory so a forced exit leaves no segment.
        WaitForAck(fd, 5000);
        return 3;
    }
    if (!Init("cmw_transport_sender")) {
        return 4;
    }
    auto transmitter = Transport::Instance()->CreateTransmitter<TransportMessage>(
        MakeAttributes(channel, scenario), mode);
    if (!transmitter) {
        return 5;
    }

    auto publish = [&](uint64_t sequence) {
        auto message = std::make_shared<TransportMessage>();
        message->sequence = sequence;
        message->payload = Payload(sequence, sizes);
        return transmitter->Transmit(message);
    };

    // Only the discovery probe may be repeated after a successful write.
    int ack = -ETIMEDOUT;
    for (int i = 0; i < 80 && ack == -ETIMEDOUT; ++i) {
        if (!publish(0)) return 6;
        ack = WaitForAck(fd, 50);
    }
    if (ack != 0) return 7;

    if (scenario == "large-burst") {
        // Do not pace writes with application ACKs. Force multiple fragmented
        // samples through a window much smaller than the burst.
        for (size_t i = 1; i <= sizes.size(); ++i) {
            if (!publish(i)) {
                std::cerr << "Burst write failed at sequence " << i << '\n';
                return 6;
            }
        }
        for (size_t i = 1; i <= sizes.size(); ++i) {
            if (WaitForAck(fd, 2000) != static_cast<int>(i)) {
                std::cerr << "Missing burst acknowledgement for sequence " << i << '\n';
                return 7;
            }
        }
        return 0;
    }

    size_t next = 1;
    if (scenario == "backpressure") {
        if (!publish(1) || WaitForAck(fd, 2000) != 1) return 7;
        // The first callback is now blocked. Depending on when RTPS ACKed
        // sample 1, the depth-one window can accept at most one more sample.
        next = 2;
        const auto start = std::chrono::steady_clock::now();
        while (next <= 3 && publish(next)) ++next;
        const auto elapsed = std::chrono::steady_clock::now() - start;
        if (!Acknowledge(fd, kResume) || next > 3 ||
            elapsed < std::chrono::milliseconds(500) || elapsed > std::chrono::seconds(3)) {
            std::cerr << "expected a bounded wait for a blocked reader\n";
            return 8;
        }
        if (next == 3 && WaitForAck(fd, 2000) != 2) return 7;
        // Resume the normal sequence below, starting with the rejected write.
    }

    for (size_t sequence = next; sequence <= sizes.size(); ++sequence) {
        if (!publish(sequence)) return 6;
        if (WaitForAck(fd, 2000) != static_cast<int>(sequence)) {
            std::cerr << "Missing acknowledgement for sequence " << sequence << '\n';
            return 7;
        }
        if (sequence == 1 && scenario == "early-exit") {
            return kEarlyExit;
        }
    }
    return 0;
}

int RunProcessTransportTest(const std::string& name, const std::string& scenario) {
    const auto mode = name == "shm" ? OptionalMode::SHM : OptionalMode::RTPS;
    Sizes sizes;
    if (scenario == "large-burst") {
        for (int i = 0; i < 10; ++i) {
            sizes.push_back(1024 * 1024);
            sizes.push_back(4 * 1024 * 1024);
        }
    } else if (scenario == "backpressure") {
        sizes = {64, 64, 64, 64};
    } else if (mode == OptionalMode::RTPS) {
        // The encoded sequence, type tags and string length add 16 bytes.
        // Straddle the original 255-byte allocation and then reuse large buffers.
        sizes = {17, 238, 239, 240, 255, 1024, 4096};
        if (scenario != "best-effort") {
            sizes.push_back(64 * 1024);
            sizes.push_back(1024 * 1024);
        }
        sizes.push_back(32);
    } else {
        sizes = {17, 255, 1024, 4096, 32};
    }
    const auto channel = "/cmw/test/process/" + name + "/" + std::to_string(getpid());
    int sockets[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) != 0) {
        return 10;
    }

    // Fork before starting either process's DDS or SHM threads.
    const pid_t child = fork();
    if (child < 0) {
        close(sockets[0]);
        close(sockets[1]);
        return 11;
    }
    if (child == 0) {
        close(sockets[0]);
        const int result = ChildSend(sockets[1], mode, channel, scenario, sizes);
        Clear();
        _exit(result);
    }

    close(sockets[1]);
    const int fd = sockets[0];
    std::mutex mutex;
    uint64_t expected = 0;
    bool valid = true;
    auto on_message = [&](const std::shared_ptr<TransportMessage>& message,
                          const MessageInfo&, const RoleAttributes&) {
        std::lock_guard<std::mutex> lock(mutex);
        if (message && message->sequence == 0 && expected > 0 &&
            message->payload == "probe") {
            return;  // A probe may already have been in flight at the first ACK.
        }
        if (!message || expected > sizes.size() || message->sequence != expected ||
            message->payload != Payload(expected, sizes)) {
            std::cerr << "Invalid message, expected sequence " << expected << '\n';
            valid = false;
            return;
        }
        if (!Acknowledge(fd, expected)) {
            valid = false;
            return;
        }
        if (scenario == "backpressure" && expected == 1 &&
            WaitForAck(fd, 4000) != kResume) {
            valid = false;
        }
        ++expected;
    };
    auto receiver = Init("cmw_transport_receiver")
        ? Transport::Instance()->CreateReceiver<TransportMessage>(
              MakeAttributes(channel, scenario), on_message, mode)
        : nullptr;

    // The child keeps its socket open until _exit, including during Clear().
    pollfd peer{fd, 0, 0};
    const int timeout_ms = scenario == "timeout" ? 500 : 9000;
    const int result = receiver && Acknowledge(fd, kReady)
        ? poll(&peer, 1, timeout_ms) : -1;
    if (result <= 0 || !(peer.revents & POLLHUP)) {
        kill(child, SIGKILL);
    }
    int status = 0;
    pid_t reaped;
    do {
        reaped = waitpid(child, &status, 0);
    } while (reaped < 0 && errno == EINTR);
    receiver.reset();
    Clear();
    close(fd);

    if (reaped != child || result < 0 || !valid) {
        return 12;
    }
    if (scenario == "timeout") {
        return result == 0 && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL &&
               expected == 0 ? 0 : 13;
    }
    const bool early = scenario == "early-exit";
    if (!WIFEXITED(status) || WEXITSTATUS(status) != (early ? kEarlyExit : 0) ||
        expected != (early ? 2 : sizes.size() + 1)) {
        std::cerr << name << " child_status=" << status
                  << " next_sequence=" << expected << '\n';
        return 14;
    }
    std::cout << name << " received=" << expected - 1 << "/" << sizes.size() << '\n';
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    const std::string name = argc >= 2 ? argv[1] : "";
    const std::string scenario = argc >= 3 ? argv[2] : "";
    if (argc > 3 || (name != "shm" && name != "rtps") ||
        (argc == 3 && scenario != "early-exit" && scenario != "timeout" &&
         !(name == "rtps" && (scenario == "best-effort" || scenario == "large-burst" ||
                              scenario == "backpressure")))) {
        std::cerr << "usage: transport_process_test <shm|rtps> "
                     "[early-exit|timeout|best-effort|large-burst|backpressure]\n";
        return 1;
    }
    return RunProcessTransportTest(name, scenario);
}
