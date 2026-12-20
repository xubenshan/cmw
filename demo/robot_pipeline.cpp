#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unistd.h>

#include <cmw/common/environment.h>
#include <cmw/common/file.h>
#include <cmw/common/global_data.h>
#include <cmw/croutine/croutine_factory.h>
#include <cmw/data/data_dispatcher.h>
#include <cmw/init.h>
#include <cmw/scheduler/scheduler_factory.h>
#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>
#include <cmw/transport/transport.h>

namespace {

using hnu::cmw::common::GlobalData;
using hnu::cmw::config::OptionalMode;
using hnu::cmw::config::RoleAttributes;
using hnu::cmw::croutine::CRoutine;
using hnu::cmw::serialize::DataStream;
using hnu::cmw::serialize::Serializable;
using hnu::cmw::transport::MessageInfo;
using hnu::cmw::transport::Receiver;
using hnu::cmw::transport::Transport;
using Clock = std::chrono::steady_clock;

constexpr uint64_t kFrameCount = 50;
constexpr std::chrono::milliseconds kPeriod(20);

uint64_t NowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               Clock::now().time_since_epoch()).count();
}

struct LaserScan : public Serializable {
    uint64_t sequence = 0;
    uint64_t timestamp_ns = 0;
    float nearest_obstacle_m = 0.0F;

    SERIALIZE(sequence, timestamp_ns, nearest_obstacle_m)
};

struct Obstacle : public Serializable {
    uint64_t sequence = 0;
    uint64_t timestamp_ns = 0;
    bool detected = false;

    SERIALIZE(sequence, timestamp_ns, detected)
};

struct MotionPlan : public Serializable {
    uint64_t sequence = 0;
    uint64_t timestamp_ns = 0;
    float target_mps = 0.0F;

    SERIALIZE(sequence, timestamp_ns, target_mps)
};

struct VelocityCommand : public Serializable {
    uint64_t sequence = 0;
    uint64_t timestamp_ns = 0;
    float linear_mps = 0.0F;

    SERIALIZE(sequence, timestamp_ns, linear_mps)
};

RoleAttributes MakeAttributes(const std::string& topic) {
    RoleAttributes attr{};
    attr.channel_name = topic + "/" + std::to_string(getpid());
    attr.channel_id = GlobalData::RegisterChannel(attr.channel_name);
    attr.host_name = GlobalData::Instance()->HostName();
    attr.host_ip = GlobalData::Instance()->HostIp();
    attr.process_id = GlobalData::Instance()->ProcessId();
    attr.node_name = "robot_pipeline";
    attr.node_id = GlobalData::RegisterNode(attr.node_name);
    return attr;
}

// The RTPS listener only queues data. The Classic scheduler runs each stage
// on its own coroutine, outside the DDS receive callback.
template <typename Input>
class Stage {
 public:
    template <typename Callback>
    Stage(const std::string& name, const RoleAttributes& attr, Callback process)
        : name_(name) {
        auto visitor = std::make_shared<hnu::cmw::data::DataVisitor<Input>>(
            attr.channel_id, 2);
        auto factory = hnu::cmw::croutine::CreateRoutineFactory<Input>(
            [this, process](const std::shared_ptr<Input>& message) {
                priority_ = CRoutine::GetCurrentRoutine()->priority();
                if (!message || message->sequence != count_ + 1 ||
                    !process(*message)) {
                    failed_ = true;
                    std::cerr << name_ << " failed at frame " << count_ + 1 << '\n';
                    return;
                }
                ++count_;
            }, visitor);
        scheduled_ = hnu::cmw::scheduler::Instance()->CreateTask(factory, name_);
        if (scheduled_) {
            receiver_ = Transport::Instance()->CreateReceiver<Input>(
                attr, [](const std::shared_ptr<Input>& message, const MessageInfo&,
                         const RoleAttributes& source) {
                    hnu::cmw::data::DataDispatcher<Input>::Instance()->Dispatch(
                        source.channel_id, message);
                }, OptionalMode::RTPS);
        }
    }

    ~Stage() { Stop(); }
    Stage(const Stage&) = delete;
    Stage& operator=(const Stage&) = delete;

    void Stop() {
        receiver_.reset();
        if (scheduled_) {
            hnu::cmw::scheduler::Instance()->RemoveTask(name_);
            scheduled_ = false;
        }
    }

    bool ready() const { return receiver_ != nullptr; }
    bool complete() const { return !failed_ && count_ == kFrameCount; }
    uint64_t count() const { return count_; }
    uint32_t priority() const { return priority_; }

 private:
    const std::string name_;
    bool scheduled_ = false;
    bool failed_ = false;
    std::shared_ptr<Receiver<Input>> receiver_;
    uint64_t count_ = 0;
    uint32_t priority_ = 0;
};

struct RobotSimulator {
    std::mutex mutex;
    std::condition_variable condition;
    uint64_t commands = 0;
    uint64_t stops = 0;
    uint64_t last_timestamp_ns = 0;
    uint64_t last_latency_ns = 0;
    uint64_t total_latency_ns = 0;
    double position_m = 0;
    bool failed = false;

    void Apply(const VelocityCommand& cmd) {
        const auto now = NowNs();
        std::lock_guard<std::mutex> lock(mutex);
        // The sensor places an obstacle ahead on every fifth frame.
        const float expected = cmd.sequence % 5 == 0 ? 0.0F : 0.5F;
        if (cmd.sequence != commands + 1 || cmd.linear_mps != expected ||
            cmd.timestamp_ns == 0 || cmd.timestamp_ns > now) {
            failed = true;
        } else {
            ++commands;
            if (cmd.linear_mps == 0.0F) {
                ++stops;
            }
            position_m += cmd.linear_mps *
                          std::chrono::duration<double>(kPeriod).count();
            last_timestamp_ns = cmd.timestamp_ns;
            last_latency_ns = now - cmd.timestamp_ns;
            total_latency_ns += last_latency_ns;
        }
        condition.notify_one();
    }

    bool WaitForCommand(const LaserScan& frame) {
        std::unique_lock<std::mutex> lock(mutex);
        return condition.wait_for(lock, std::chrono::seconds(2), [&] {
            return failed || commands >= frame.sequence;
        }) && !failed && commands == frame.sequence &&
            last_timestamp_ns == frame.timestamp_ns;
    }
};

int RunPipeline() {
    const auto scan = MakeAttributes("/sim/scan");
    const auto obstacle = MakeAttributes("/sim/obstacle");
    const auto plan = MakeAttributes("/sim/plan");
    const auto command = MakeAttributes("/sim/cmd_vel");
    auto transport = Transport::Instance();
    auto sensor = transport->CreateTransmitter<LaserScan>(scan, OptionalMode::RTPS);
    auto obstacles = transport->CreateTransmitter<Obstacle>(obstacle, OptionalMode::RTPS);
    auto plans = transport->CreateTransmitter<MotionPlan>(plan, OptionalMode::RTPS);
    auto commands = transport->CreateTransmitter<VelocityCommand>(command, OptionalMode::RTPS);
    if (!sensor || !obstacles || !plans || !commands) {
        return 2;
    }

    RobotSimulator robot;
    auto simulator = transport->CreateReceiver<VelocityCommand>(
        command, [&](const std::shared_ptr<VelocityCommand>& cmd,
                     const MessageInfo&, const RoleAttributes&) {
            robot.Apply(*cmd);
        }, OptionalMode::RTPS);

    // Construct downstream first so producers stop before their consumers.
    Stage<MotionPlan> controller("controller", plan, [&](const MotionPlan& in) {
        auto out = std::make_shared<VelocityCommand>();
        out->sequence = in.sequence;
        out->timestamp_ns = in.timestamp_ns;
        out->linear_mps = std::min(0.5F, in.target_mps);
        return commands->Transmit(out);
    });
    Stage<Obstacle> planner("planner", obstacle, [&](const Obstacle& in) {
        auto out = std::make_shared<MotionPlan>();
        out->sequence = in.sequence;
        out->timestamp_ns = in.timestamp_ns;
        out->target_mps = in.detected ? 0.0F : 0.8F;
        return plans->Transmit(out);
    });
    Stage<LaserScan> perception("perception", scan, [&](const LaserScan& in) {
        auto out = std::make_shared<Obstacle>();
        out->sequence = in.sequence;
        out->timestamp_ns = in.timestamp_ns;
        out->detected = in.nearest_obstacle_m < 1.0F;
        return obstacles->Transmit(out);
    });
    if (!simulator || !controller.ready() || !planner.ready() || !perception.ready()) {
        return 3;
    }

    std::this_thread::sleep_for(std::chrono::seconds(1));
    const auto start = Clock::now();
    uint64_t first_ns = 0;
    uint64_t last_ns = 0;
    for (uint64_t i = 1; i <= kFrameCount; ++i) {
        std::this_thread::sleep_until(start + kPeriod * (i - 1));
        auto frame = std::make_shared<LaserScan>();
        frame->sequence = i;
        frame->nearest_obstacle_m = i % 5 == 0 ? 0.6F : 2.0F;
        frame->timestamp_ns = NowNs();
        if (i == 1) {
            first_ns = frame->timestamp_ns;
        }
        last_ns = frame->timestamp_ns;
        if (!sensor->Transmit(frame) || !robot.WaitForCommand(*frame)) {
            std::cerr << "Invalid or missing command at frame " << i << '\n';
            return 4;
        }
    }

    perception.Stop();
    planner.Stop();
    controller.Stop();
    simulator.reset();
    std::lock_guard<std::mutex> lock(robot.mutex);
    std::cout << "robot_pipeline scans=" << perception.count()
              << " obstacles=" << planner.count()
              << " plans=" << controller.count()
              << " commands=" << robot.commands
              << " moving=" << robot.commands - robot.stops
              << " stops=" << robot.stops
              << " position_m=" << robot.position_m
              << " period_ms=" << kPeriod.count()
              << " mean_period_ms=" << (last_ns - first_ns) / (1e6 * (kFrameCount - 1))
              << " mean_latency_us=" << robot.total_latency_ns / (1e3 * robot.commands)
              << " last_latency_us=" << robot.last_latency_ns / 1e3
              << " priorities=" << perception.priority() << ',' << planner.priority()
              << ',' << controller.priority() << '\n';
    return !robot.failed && perception.complete() &&
           planner.complete() && controller.complete() &&
           robot.commands == kFrameCount && robot.stops == kFrameCount / 5 &&
           controller.priority() > planner.priority() &&
           planner.priority() > perception.priority() ? 0 : 5;
}

}  // namespace

int main() {
    if (!hnu::cmw::Init("cmw_robot_pipeline")) {
        return 1;
    }
    auto global = GlobalData::Instance();
    global->SetProcessGroup("robot_pipeline");
    const auto config = hnu::cmw::common::GetAbsolutePath(
        hnu::cmw::common::WorkRoot(), "conf/robot_pipeline.conf");
    if (!hnu::cmw::common::PathExists(config) ||
        !global->Config().scheduler_conf.routine_num) {
        std::cerr << "Set CMW_PATH to the cmw source directory.\n";
        hnu::cmw::Clear();
        return 1;
    }
    const int result = RunPipeline();
    hnu::cmw::Clear();
    return result;
}
