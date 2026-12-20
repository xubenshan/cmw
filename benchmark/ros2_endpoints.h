#ifndef CMW_BENCHMARK_ROS2_ENDPOINTS_H_
#define CMW_BENCHMARK_ROS2_ENDPOINTS_H_

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <rclcpp/executors/single_threaded_executor.hpp>
#include <rclcpp/node.hpp>
#include <rclcpp/utilities.hpp>
#include <rmw/rmw.h>
#include <std_msgs/msg/u_int8_multi_array.hpp>

#include "transport_options.h"

namespace cmw_bench {
namespace ros2 {

using Message = std_msgs::msg::UInt8MultiArray;
constexpr size_t kHeaderBytes = 2 * sizeof(uint64_t);

inline std::string Topic(uint64_t session) {
    return "/cmw/benchmark/ros2/s" + std::to_string(session);
}

inline rclcpp::QoS Qos(const Options& opt) {
    return rclcpp::QoS(rclcpp::KeepLast(opt.depth)).reliable().durability_volatile();
}

inline rclcpp::Node::SharedPtr Node(const std::string& role, uint64_t session) {
    rclcpp::NodeOptions options;
    // Exercise the RMW path even when both endpoints share a process.
    options.use_intra_process_comms(false).enable_rosout(false)
        .start_parameter_services(false).start_parameter_event_publisher(false);
    return rclcpp::Node::make_shared("cmw_bench_" + role + "_" + std::to_string(session),
                                     options);
}

inline void WriteLE(uint8_t* dst, uint64_t value) {
    for (size_t i = 0; i < sizeof(value); ++i) {
        dst[i] = static_cast<uint8_t>(value >> (8 * i));
    }
}

inline uint64_t ReadLE(const uint8_t* src) {
    uint64_t value = 0;
    for (size_t i = 0; i < sizeof(value); ++i) {
        value |= static_cast<uint64_t>(src[i]) << (8 * i);
    }
    return value;
}

}  // namespace ros2

inline void Shutdown() {
    if (rclcpp::ok()) rclcpp::shutdown();
}

inline bool Initialize(const char* name) {
    try {
        const char* argv[] = {name, nullptr};
        rclcpp::init(1, argv);
        const char* rmw = rmw_get_implementation_identifier();
        if (rmw && std::strcmp(rmw, "rmw_fastrtps_cpp") == 0) return true;
        std::cerr << "Expected RMW_IMPLEMENTATION=rmw_fastrtps_cpp, got "
                  << (rmw ? rmw : "unknown") << '\n';
        Shutdown();
    } catch (const std::exception& e) {
        std::cerr << "ROS 2 initialization requires RMW_IMPLEMENTATION=rmw_fastrtps_cpp: "
                  << e.what() << '\n';
    }
    return false;
}

class Publisher {
 public:
    Publisher(const Options& opt, uint64_t session)
        : node_(ros2::Node("publisher", session)),
          publisher_(node_->create_publisher<ros2::Message>(ros2::Topic(session),
                                                           ros2::Qos(opt))) {
        sample_.data.assign(ros2::kHeaderBytes + opt.bytes, 'x');
    }

    bool Write(uint64_t sequence, uint64_t timestamp_ns) {
        if (!rclcpp::ok()) return false;
        auto* header = sample_.data.data();
        ros2::WriteLE(header, sequence);
        ros2::WriteLE(header + sizeof(sequence), timestamp_ns);
        publisher_->publish(sample_);
        return true;
    }

 private:
    rclcpp::Node::SharedPtr node_;
    rclcpp::Publisher<ros2::Message>::SharedPtr publisher_;
    ros2::Message sample_;
};

class Receivers {
 public:
    ~Receivers() {
        if (worker_.joinable()) {
            // Also wake spin if the control path exits before calling Shutdown.
            Shutdown();
            worker_.join();
        }
    }

    void Subscribe(const Options& opt, uint64_t session,
                   std::function<void(size_t, uint64_t, uint64_t, bool)> on_sample) {
        if (worker_.joinable()) throw std::logic_error("ROS 2 receivers already active");
        node_ = ros2::Node("receiver", session);
        const auto topic = ros2::Topic(session);
        const auto qos = ros2::Qos(opt);
        for (size_t i = 0; i < opt.consumers; ++i) {
            subscriptions_.push_back(node_->create_subscription<ros2::Message>(
                topic, qos, [i, bytes = opt.bytes, on_sample](const ros2::Message& msg) {
                    const auto& data = msg.data;
                    if (data.size() < ros2::kHeaderBytes) {
                        // Sequence zero is reserved for discovery probes.
                        on_sample(i, UINT64_MAX, 0, false);
                        return;
                    }
                    const auto seq = ros2::ReadLE(data.data());
                    const auto timestamp = ros2::ReadLE(data.data() + sizeof(seq));
                    const bool valid = data.size() - ros2::kHeaderBytes == bytes &&
                                       bytes && data[ros2::kHeaderBytes] == 'x' &&
                                       data.back() == 'x';
                    on_sample(i, seq, timestamp, valid);
                }));
        }
        // No ROS objects may be constructed before the benchmark forks.
        executor_ = std::make_unique<rclcpp::executors::SingleThreadedExecutor>();
        executor_->add_node(node_);
        worker_ = std::thread([this] {
            try {
                executor_->spin();
            } catch (const std::exception& e) {
                std::cerr << "ROS 2 executor failed: " << e.what() << '\n';
                Shutdown();
            }
        });
    }

 private:
    rclcpp::Node::SharedPtr node_;
    std::vector<rclcpp::Subscription<ros2::Message>::SharedPtr> subscriptions_;
    std::unique_ptr<rclcpp::executors::SingleThreadedExecutor> executor_;
    std::thread worker_;
};

}  // namespace cmw_bench
#endif  // CMW_BENCHMARK_ROS2_ENDPOINTS_H_
