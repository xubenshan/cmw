# 🤖 机器人通信中间件

**CMW** 是面向 Linux 机器人系统的通信中间件项目，参考了 CyberRT 的节点与协程设计。感知、规划和控制模块通过话题交换数据，Classic 调度器按任务组和优先级安排订阅回调与异步任务的执行。

[🏗️ 项目架构](#项目架构) · [消息传输流程](#消息传输流程) · [🚀 快速开始](#快速开始) · [避障仿真](#避障仿真) · [发布与订阅](#发布与订阅) · [⚙️ 通信与调度](#通信与调度配置) · [📊 测试与性能](#测试与性能评估) · [常见问题](#常见问题) · [源码导航](#源码导航)

## 项目架构

应用可以通过 `Node` 管理发布和订阅，也可以像图中的[避障仿真](#避障仿真)一样直接使用 `Transport`。跨机通信使用 RTPS，同机还可选择普通共享内存（SHM）或零拷贝 SHM。

[![CMW 整体架构。上方展示从传感器到模拟底盘的避障流程。下方展示节点接口、三种传输方式、消息分发、订阅队列、数据访问与融合、Classic 协程调度、异步任务、配置与拓扑发现。](doc/image/cmw-architecture.svg)](doc/image/cmw-architecture.svg)

## 消息传输流程

在 [Node 测距示例](#编写一个测距示例)中，`range_sensor` 向 `/demo/range_mm` 发布 **600 mm**，`range_monitor` 在订阅回调中读取这个值。示例默认使用 RTPS。下图每列代表一种传输方式，沿其中一列向下读，就能看到这一帧如何进入订阅队列，最终交给用户回调。

[![Node 消息传输流程。RTPS 和普通 SHM 对消息编码、传输、解码，零拷贝 SHM 直接交付共享块的只读借用。消息进入各自的订阅队列后，Classic 恢复协程，协程取出消息、按需留存历史并执行回调。](doc/image/cmw-message-flow.svg)](doc/image/cmw-message-flow.svg)

**`Publish()` 成功时，回调可能还没执行。** 队列从空变为非空时会通知 Classic。协程处理完一帧后释放当前消息引用并让出执行权，下次调度时继续取帧，队列为空才等待新消息。

**零拷贝时，队列里保存的是只读借用。** 如果异步任务仍持有借用，即使回调已经返回，共享块也会继续被占用。等所有相关读者都释放借用且读取进度越过这一帧，发布端才能复用该块。参见[零拷贝示例](#如何使用-shm-零拷贝)。

<details>
<summary><strong>沿着源码追踪这条消息</strong></summary>

**创建端点。** 收发双方需要为同一话题选择相同的传输方式。[NodeChannelImpl](node/node_channel_impl.h) 依次检查端点显式配置、话题配置和进程默认值。[Transport](transport/transport.h) 据此创建收发端。零拷贝使用专用的 `CreateZeroCopyPublisher` 和 `CreateZeroCopySubscriber` 接口。

| 通信方式 | 发布端 | 接收端 |
| --- | --- | --- |
| RTPS | [RtpsTransmitter](transport/transmitter/rtps_transmitter.h) 用 `DataStream` 编码，通过 Fast DDS 写出 | [RtpsDispatcher](transport/dispatcher/rtps_dispatcher.h) 解码后，接收回调通过 [DataDispatcher](data/data_dispatcher.h) 按通道分发 |
| 普通 SHM | [ShmTransmitter](transport/transmitter/shm_transmitter.h) 将编码后的字节写入 [ShmQueue](transport/shm/shm_queue.cpp) | [ShmDispatcher](transport/dispatcher/shm_dispatcher.cpp) 的通道工作线程取帧并解码，接收回调直接入队 |
| 零拷贝 SHM | 发布者通过 [WritableLoan](transport/shm/zero_copy.h) 在共享块内构造数据并提交 | [ShmDispatcher](transport/dispatcher/shm_dispatcher.cpp) 取出只读借用，接收回调将其智能指针直接入队，最后由 [ShmQueue::ReleaseRead](transport/shm/shm_queue.cpp) 更新读取进度 |

如果控制节点和记录节点都订阅测距话题，它们各有一个 [PendingQueue](data/pending_queue.h)。控制节点可用 `KEEP_LATEST` 只保留最新距离，记录节点可用 `BLOCK` 等待空位。具体行为见[队列策略与丢弃统计](#选择队列溢出策略)。

[Classic 调度器](scheduler/policy/scheduler_classic.cpp)恢复[订阅协程](croutine/croutine_factory.h)后，协程调用 `TryFetch()` 取帧。[Subscriber](node/subscriber.h) 先按历史深度更新 [Blocker](blocker/blocker.h)，再执行用户回调。

</details>

<details>
<summary><strong>接收线程、订阅协程和异步任务如何分工？</strong></summary>

| 执行位置 | 工作内容 |
| --- | --- |
| 发布线程 | 调用 `Publish()`，或先 `Loan()` 再提交。写端历史窗口或共享块耗尽时可能需要等待 |
| Fast DDS 监听回调 | 接收并分发 RTPS 消息。进程内同话题、同消息类型且 QoS 兼容的订阅可以[复用接收端](node/subscriber_base.h) |
| SHM 轮询线程与通道工作线程 | 轮询线程检查进度，通道工作线程负责取帧和投递。不同通道可以并行 |
| Classic 工作线程 | [ClassicContext](scheduler/policy/classic_context.cpp) 维护就绪队列和定时器，[Processor](scheduler/processor.cpp) 恢复选中的协程。单个订阅的回调串行执行 |
| Async 工作协程 | [TaskManager](task/task_manager.cpp) 使用独立任务队列，与订阅协程共用 Classic 调度资源，结果或异常通过 `future` 返回 |

**直连 Transport 时**，应用自行安排接收回调。在[避障仿真](demo/robot_pipeline.cpp)中，感知、规划和控制各有一个输入话题。接收回调通过 `DataDispatcher` 将消息写入 [ChannelBuffer](data/channel_buffer.h)，[DataNotifier](data/data_notifier.h) 通知调度器唤醒对应协程，协程再通过 [DataVisitor](data/data_visitor.h) 取数。模拟底盘直接在接收回调中执行速度指令。

**两到四路输入**可使用 [AllLatest](data/all_latest.h) 组合。第一路消息到达时，框架取其余各路的最新值。如果有一路尚未收到数据，本次就不生成组合结果。

</details>

<details>
<summary><strong>进程如何启动、发现节点和退出？</strong></summary>

CMW 以静态库链接到应用进程，无需独立的消息代理。一个进程可以创建多个节点，同一节点也可以同时发布和订阅。

1. **启动。** [Init()](init.cpp) 初始化日志，通过 [GlobalData](common/global_data.cpp) 加载[全局配置](conf/cmw.pb.conf)。传输、发现和调度模块按需创建。
2. **发现。** [TopologyManager](discovery/topology_manager.h) 通过独立的 RTPS 参与者同步加入和离开事件。[NodeManager](discovery/specific_manager/node_manager.cpp) 管理节点，[ChannelManager](discovery/specific_manager/channel_manager.cpp) 管理话题与端点关系。即使业务数据走 SHM，发现事件仍走 RTPS。
3. **退出。** 停止发布、释放借用并销毁端点后，从外部线程调用 `Clear()`，依次清理异步任务、调度器、拓扑管理器、分发器和传输层。

排查首帧漏收时，注意区分 `HasSubscriber()` 查到订阅者、`Publish()` 写入成功和订阅回调实际收到消息这三个阶段。[跨进程测试](tests/node_transport_process_test.cpp)会分别验证发现与交付。

</details>

## 快速开始

第一次运行建议先跑 [`cmw_robot_pipeline`](demo/robot_pipeline.cpp)。它会模拟 50 帧测距数据，经过感知、规划和控制后，检查机器人能否在 10 次遇到障碍物时停车。整个过程只需一个进程，可以在没有机器人硬件的环境中运行。

项目使用 CMake 3.16 及以上版本、支持 C++14 的编译器、Fast DDS、Fast CDR、foonathan_memory 和 UUID 开发库。协程上下文切换提供 x86-64 与 AArch64 两套汇编实现。以下命令面向 Ubuntu 24.04，批量基准和部分测试还需要 Python 3。

### 1. 准备依赖并获取代码

如果使用 Ubuntu 系统软件包，可以按[持续集成配置](.github/workflows/ci.yml)安装依赖。

```bash
sudo apt-get update
sudo apt-get install -y git cmake g++ python3 uuid-dev \
  libfastcdr-dev libfastrtps-dev libfoonathan-memory-dev
```

如果已经安装 ROS 2 Jazzy 并包含上述 Fast DDS 相关依赖，可以直接使用 `/opt/ros/jazzy` 下的库。CMW 核心库可独立运行，只有可选的 ROS 2 对照基准会使用 `rclcpp`。

```bash
git clone https://github.com/xubenshan/cmw.git cmw
cd cmw
```

保留源码目录名 `cmw`。项目使用 `#include <cmw/...>` 形式的头文件路径，CMake 会把源码目录的上一级加入头文件搜索路径。

### 2. 配置并编译

使用系统软件包时，执行以下配置命令。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DFASTDDS_PREFIX=/usr
```

使用 ROS 2 Jazzy 自带的依赖时，改用下面这条配置命令。`/opt/ros/jazzy` 也是项目的默认搜索前缀。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DFASTDDS_PREFIX=/opt/ros/jazzy
```

选定一种配置后，编译并运行。后续命令都从 `cmw` 源码根目录执行。

```bash
cmake --build build -j4
export CMW_PATH="$PWD"
./build/cmw_robot_pipeline
ctest --test-dir build --output-on-failure
```

`CMW_PATH` 指向包含 `conf/` 的源码根目录。新开终端后需要重新设置。旧版 CTest 如不支持 `--test-dir`，可执行 `(cd build && ctest --output-on-failure)`。

### 3. 检查运行结果

仿真正常结束时会打印一行以 `robot_pipeline` 开头的统计。下面摘录一次运行中可以复核的字段，换行便于阅读。

```text
robot_pipeline scans=50 obstacles=50 plans=50 commands=50
moving=40 stops=10 position_m=0.4 period_ms=20
mean_period_ms=20.0287 mean_latency_us=169.804 last_latency_us=161.418
priorities=4,8,12
```

先检查四个阶段是否各处理了 50 帧、停车次数是否为 10，再看实测周期与延迟。时间统计随机器和系统负载变化。默认构建开启测试和基准，使用 `ctest --test-dir build -N` 查看当前构建注册的全部用例。

## 避障仿真

当模拟传感器检测到前方 **0.6 米** 有障碍物时，感知模块标记障碍，规划模块将目标速度设为零，控制模块发出停车指令。

[仿真程序](demo/robot_pipeline.cpp)在单进程内通过 `Transport` 直接创建四组 RTPS 收发端。运行时会在下表的话题名后追加 `/<进程号>`，以区分不同运行实例。

| 话题 | 消息类型 | 发送方 → 接收方 | 这一帧发生了什么 |
| --- | --- | --- | --- |
| `/sim/scan` | `LaserScan` | 传感器 → 感知 | 每 5 帧出现一次距离 0.6 m 的障碍物，其余帧距离为 2.0 m |
| `/sim/obstacle` | `Obstacle` | 感知 → 规划 | 最近障碍物距离小于 1.0 m 时，`detected` 为真 |
| `/sim/plan` | `MotionPlan` | 规划 → 控制 | 有障碍时目标速度为 0，无障碍时为 0.8 m/s |
| `/sim/cmd_vel` | `VelocityCommand` | 控制 → 模拟底盘 | 将速度限制在 0.5 m/s 以内，底盘检查指令并累计位移 |

**为什么最终位移是 0.4 米？** 50 帧中有 10 帧停车，其余 40 帧按 0.5 m/s 行驶。模拟底盘按固定的 20 ms 步长积分，得到 `40 × 0.5 × 0.02 = 0.4 m`。

每一帧都携带序号和最初的采样时间戳。程序发出一帧后，最多等待 2 秒接收对应速度指令，再继续下一帧。`mean_period_ms` 是实测平均采样间隔，`mean_latency_us` 是从采样到模拟底盘收到指令的平均耗时。这个示例验证处理顺序和控制逻辑，无法据此推断真实硬件上的实时性或持续吞吐能力。

## 发布与订阅

要直接体验 `Node` 接口，可以运行 `CMW_PATH="$PWD" ./build/cmw_test_node`。该测试创建一个发布者和两个订阅者，先让两者各收到 16 条消息，再关闭其中一个，确认另一个可以继续收到后续 4 条消息。

### 编写一个测距示例

下面的程序在同一进程创建两个节点，通过 `/demo/range_mm` 发送以毫米为单位的模拟距离。在 `cmw/` 的上一级目录新建 `range_demo/`，将代码保存为 `range_demo/main.cpp`。

```cpp
#include <cmw/init.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <thread>

bool SendRange() {
    auto sensor = hnu::cmw::CreateNode("range_sensor");
    auto monitor = hnu::cmw::CreateNode("range_monitor");
    auto received = std::make_shared<std::atomic<bool>>(false);
    auto sub = monitor->CreateSubscriber<std::uint64_t>(
        "/demo/range_mm", [received](const std::shared_ptr<std::uint64_t>& mm) {
            if (*mm == 600) {
                received->store(true);
            }
        });
    auto pub = sensor->CreatePublisher<std::uint64_t>("/demo/range_mm");
    if (!sub || !pub) {
        return false;
    }

    // 在端点匹配期间重复发送同一测量值，最多尝试 60 次。
    for (int i = 0; i < 60 && !received->load(); ++i) {
        if (!pub->Publish(std::uint64_t{600})) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return received->load();
}

int main() {
    if (!hnu::cmw::Init("range_demo")) {
        return 1;
    }
    const bool ok = SendRange();
    hnu::cmw::Clear();
    std::cout << (ok ? "收到距离 600 mm" : "测距消息交付失败") << std::endl;
    return ok ? 0 : 1;
}
```

在 `range_demo/CMakeLists.txt` 中引入本仓库的 `cmw` 静态库目标。

```cmake
cmake_minimum_required(VERSION 3.16)
project(range_demo LANGUAGES CXX ASM)
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
add_subdirectory(../cmw cmw-build EXCLUDE_FROM_ALL)
add_executable(range_demo main.cpp)
target_link_libraries(range_demo PRIVATE cmw)
```

在 `cmw/` 目录中编译并运行示例。下面使用 Jazzy 的依赖路径，使用系统包时把前缀改为 `/usr`。

```bash
cmake -S ../range_demo -B ../range_demo/build -DCMAKE_BUILD_TYPE=Release \
  -DFASTDDS_PREFIX=/opt/ros/jazzy
cmake --build ../range_demo/build --target range_demo -j4
CMW_PATH="$PWD" ../range_demo/build/range_demo
```

成功时终端会显示 `收到距离 600 mm`。节点、发布者和订阅者对象随 `SendRange` 返回而析构，随后 `Clear()` 清理全局资源。示例反复发送的是同一个传感器读数。对于执行动作的指令，应根据业务设计序号、确认和去重机制，避免重复执行。

### 定义自己的消息

`DataStream` 支持整数、浮点数、字符串、常用容器和自定义类型。需要同时传递帧号与测量值时，可以继承 `Serializable`，用 `SERIALIZE` 声明字段及其编码顺序。

```cpp
#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>
#include <cstdint>

using hnu::cmw::serialize::DataStream;

struct RangeSample : public hnu::cmw::serialize::Serializable {
    std::uint64_t sequence = 0;
    float distance_m = 0.0F;

    SERIALIZE(sequence, distance_m)
};
```

收发两端都应使用 `RangeSample` 作为模板参数，并保持字段类型和顺序一致。新增或调整字段时应同步更新两端并验证兼容性。项目对旧版拓扑消息单独实现了兼容读取，缺少 `channel_id` 时会根据话题名恢复该值，这一处理只适用于拓扑协议。

## 通信与调度配置

- **通信方式**　[选型](#如何选择传输方式) · [Node 配置](#在-node-层统一配置) · [零拷贝示例](#如何使用-shm-零拷贝) · [共享内存背压](#共享内存的交付与背压)
- **消息积压**　[QoS 与订阅队列](#qos-与订阅队列) · [溢出策略与统计](#选择队列溢出策略)
- **任务执行**　[协程调度](#协程如何调度) · [CPU 绑定](#classic-工作线程的-cpu-绑定与调度策略) · [异步任务](#异步任务队列与过载处理)

### 如何选择传输方式

| 方式 | 适用范围 | 传输过程 | 使用要点 |
| --- | --- | --- | --- |
| RTPS | 同进程、同机跨进程、网络可达的跨机通信 | 使用 Fast DDS 的实时发布订阅协议（RTPS）收发序列化数据 | `Node` 默认使用此路径。跨机运行时设置 `CMW_IP` 并确认双方可以完成发现 |
| SHM | 同一台主机上可以共享内存段的进程 | 每个通道使用有界环形队列。发送端按序发布，各接收进程独立记录读取进度 | 两端选择 `SHM`，保留原有可序列化消息和发布订阅接口 |
| SHM 零拷贝 | 同机图像、点云、固定布局传感器数据 | 发布者在共享块中直接填充载荷，订阅者借用同一块只读访问 | 通过 Node 借用接口或底层 Transport 借用接口使用，详见[零拷贝图像示例](doc/shm_zero_copy.md) |

### 在 Node 层统一配置

`CMW_IP` 在进程首次加载全局配置时读取一次，RTPS 单播、拓扑发现和 SHM 的主机标识共用该地址。未设置时使用 `127.0.0.1`，显式指定回环地址也会保留。空字符串或无效 IPv4 地址会导致 `Init()` 失败。跨机通信时，请在各自进程启动前指定本机可达的 IPv4 地址。同机使用 SHM 的进程应统一设置，并在升级后一起重启，避免沿用旧版自动选择的网卡地址。

在两端的 [`$CMW_PATH/conf/cmw.pb.conf`](conf/cmw.pb.conf) 中保留原来的 `scheduler_conf`，按需增加 `transport_conf`。下面的例子让控制指令默认走 RTPS，同机测距走普通 SHM，深度图走零拷贝 SHM。

```json
{
  "scheduler_conf": { "routine_num": 100, "default_proc_num": 2 },
  "transport_conf": {
    "default_mode": "RTPS",
    "channel_modes": {
      "/demo/range_mm": "SHM",
      "/camera/depth": "SHM_ZERO_COPY"
    }
  }
}
```

**选择顺序为端点显式指定、话题名精确匹配、进程默认值。** 未找到配置文件、旧文件没有 `transport_conf` 或省略 `default_mode` 时，默认值均为 RTPS。文件存在却无法读取、格式错误或使用了未知模式时，`Init()` 返回 `false`，请检查日志。配置在进程首次加载全局数据时读取，改动后需重启。收发双方各自选路，框架不会根据位置自动切换、跨模式转发或在发送失败后改走其他协议。

普通 SHM 与 RTPS 共享同一套消息接口。只修改上述配置，[测距示例](#编写一个测距示例)即可切到普通 SHM。也可以在代码中单独覆盖某个端点，如下所示。

```cpp
using namespace hnu::cmw;
auto pub = sensor->CreatePublisher<std::uint64_t>("/demo/range_mm", config::SHM);
SubscriberConfig options;
options.channel_name = "/demo/range_mm";
options.transport_mode = config::SHM;
options.pending_queue_size = 8;
auto sub = monitor->CreateSubscriber<std::uint64_t>(
    options, [](const std::shared_ptr<std::uint64_t>& mm) {
        std::cout << *mm << " mm\n";
    });
if (!pub || !sub || !pub->Publish(std::uint64_t{600})) return false;
```

- 订阅的简写是 `CreateSubscriber<T>(name, callback, config::SHM)`。也可给两端的 `RoleAttributes::transport_mode` 赋值。传入 `MODE_DEFAULT` 表示按配置选择，创建后用 `GetTransportMode()` 查看最终结果。
- 同一个 Node 可以订阅同名话题的三种模式，每种模式只能有一个活动订阅。用 `GetSubscriber<T>(name, mode)` 取回指定订阅，省略模式时按配置查找。`Shutdown()` 后可以重建订阅。
- `HasSubscriber()`、`HasPublisher()`、`GetSubscribers()` 和 `GetPublishers()` 按话题和模式匹配。两种 SHM 还要求主机名和 IP 一致。全量诊断可用 `ChannelManager::GetReadersOfChannel` 和 `GetWritersOfChannel`。发现事件始终走 RTPS，原 RTPS 发现报文格式保持不变。
- 普通消息不能直接选 `SHM_ZERO_COPY`。这时创建会返回空指针。应用需要使用下方的借用类型，在共享块里生成数据。零拷贝端点也不能指定 RTPS 或普通 SHM。

### 如何使用 SHM 零拷贝

在 Node 层，`CreateZeroCopyPublisher` 和 `CreateZeroCopySubscriber` 显式选择零拷贝。下面的片段假设 `sensor` 和 `monitor` 已经创建，并且在接收完成之前保持存活。

```cpp
using namespace hnu::cmw;
struct DepthFrame {
    std::uint64_t seq;
    std::uint16_t depth_mm[480][640];
};

auto pub = sensor->CreateZeroCopyPublisher("/camera/depth");
auto sub = monitor->CreateZeroCopySubscriber(
    "/camera/depth", [](const std::shared_ptr<const transport::ReadableLoan>& sample) {
        const auto* frame = sample->As<DepthFrame>();
        if (frame) std::cout << frame->seq << " " << frame->depth_mm[240][320] << " mm\n";
    });
if (!pub || !sub) return false;
auto loan = pub->Loan(sizeof(DepthFrame));
if (!loan) return false;
auto* frame = loan.Construct<DepthFrame>();
if (!frame) return false;
frame->seq = 1;
for (auto& row : frame->depth_mm) {
    for (auto& pixel : row) pixel = 600;
}
if (!pub->Publish(std::move(loan))) return false;
```

如果想让配置文件决定是否允许该话题使用借用接口，改用 `CreatePublisher<transport::WritableLoan>(name)` 和 `CreateSubscriber<const transport::ReadableLoan>(name, callback)`。这两种写法共用同一套实现。专用接口相当于显式指定 `SHM_ZERO_COPY`，通用接口会检查解析出的模式是否匹配。零拷贝订阅需要提供回调。

**注意共享块的归还时机。** 零拷贝订阅的本地历史深度默认是 0。回调收到数据后 `HasReceived()` 可以为真，`Observe()` 不会自动保留那一帧。如确实需要历史，可主动 `SetHistoryDepth(n)`，并在不用时 `ClearData()`。待处理队列、执行中的回调、历史快照和应用保留的智能指针都会延长共享块的占用时间。发送更大帧需要扩容时，旧块仍被借用可能导致 `Loan()` 超时。

零拷贝使用独立的[借用接口](transport/shm/zero_copy.h)，原有 `OptionalMode::SHM` 调用保持不变。两条路径可以并行使用，同名通道彼此隔离。需要收发双方都选择零拷贝，并约定相同的数据布局。

1. 发送端调用 `auto loan = tx->Loan(bytes)`，检查借用成功后，让数据源直接填充 `loan.data()`。也可用 `loan.Construct<T>()` 在块内构造满足要求的固定布局对象。
2. 调用 `tx->Publish(std::move(loan))` 后停止使用写指针。未发布的借用离开作用域时自动取消。
3. 接收回调通过 `std::shared_ptr<const ReadableLoan>` 读取 `data()` 和 `size()`。异步任务应持有该智能指针直至处理完成。所有读端都归还后，发送端才能复用此块。

业务载荷从写借用到读回调不经过 `DataStream`，不复制整帧。已有私有缓冲区再复制进借用块仍会发生一次业务拷贝。含 `std::vector`、`std::string` 或裸指针的对象应使用普通 SHM，或先改为双方约定的连续内存布局。[接口与生命周期](doc/shm_zero_copy.md)介绍了固定尺寸深度图和变长数据的用法。

### 共享内存的交付与背压

**不同 SHM 通道的回调可以并行。** 每个接收进程有一个轮询线程，只检查各通道的发布进度并通知工作线程。每个活跃的「传输模式、通道 ID」组合有一个独立工作线程，负责取帧并调用底层接收回调。普通 SHM 还需要解码，零拷贝 SHM 直接传递只读借用。图像和控制消息使用不同的话题时，耗时的图像回调不会占用控制通道的工作线程。两个回调如果访问同一份业务状态，应用需自行同步。

直接使用 `Transport` 时，同一模式、同一通道的本地订阅者共用一个读取位置，按发布顺序逐帧串行处理。一个慢回调会推迟同通道后续回调。通过 `Node` 订阅时，通道线程将消息交给各自的待处理队列，由 Classic 工作线程执行用户回调。同进程同话题存在多个同模式订阅时，默认由各个 `BLOCK` 订阅分别暂存等待入队的消息。分配到其他工作线程的订阅协程可以继续执行。普通 SHM 在将消息和元数据复制到本地后推进读取位置。零拷贝允许先归还后到的消息，读取位置只跨过连续归还的块。晚加入的订阅者从注册后的新消息开始接收。

队列已满或扩容需要等待读端时，写端的等待预算为 1 秒。超时后普通 SHM 的 `Transmit()` 返回 `false`，零拷贝的 `Loan()` 返回空借用，之前已发布的消息继续保留。业务程序需要检查返回值，结合消息时效决定重试、降频或丢弃新帧。发送成功只说明写端接受了消息，回调可能尚未执行。没有订阅者时不保留历史。

- 容量按序列化大小或借用字节数分档，最多 512 块，单条上限 32 MiB。每通道最多 64 个读端槽位。SHM 的容量与等待策略独立于下表的 DDS QoS 设置。
- 两端需要使用相同的 Linux 用户、主机 IP 配置和 IPC 命名空间，并共享 `/dev/shm`。请在初始化通信端点前完成 `fork()`。升级时需要同时更新并重启 SHM 收发端，旧版按块索引通知的进程无法与新版互通。
- 详见[共享内存队列实现](transport/shm/shm_queue.cpp)和[慢消费者复测方法](doc/transport_benchmark.md#共享内存高负载测试)。

### QoS 与订阅队列

消息从发送端到回调会经过不同层次的缓存。遇到漏帧时，应先确认是哪一层来不及处理。

| 配置项 | 作用 | 调整时要注意什么 |
| --- | --- | --- |
| `reliability` | `RELIABLE` 使用可靠传输机制，`BEST_EFFORT` 允许尽力交付 | 可靠写端的历史窗口满时会等待确认，业务回调仍可能因待处理队列已满而跳帧 |
| `durability` | `VOLATILE` 不为晚加入者回放历史。`TRANSIENT_LOCAL` 可在写端存活期间回放保留的样本 | `VOLATILE` 写端可在所有读端确认后释放样本。回放历史状态时，应检查数据是否仍然有效 |
| `history` 与 `depth` | `KEEP_LAST` 按深度保留最近的样本，`KEEP_ALL` 不按深度淘汰样本 | 高频、大载荷话题应估算内存占用。普通消息的本地 `Blocker` 也使用 `depth` 初始化历史容量，零拷贝历史默认关闭 |
| `pending_queue_size` | 控制订阅协程尚未处理的消息队列 | 必须大于 0，默认 1。增大队列可能增加排队延迟 |
| `overflow_policy` | 指定订阅队列的溢出行为 | 默认 `DROP_OLDEST`。希望减少跳帧时可选 `BLOCK`，并监测超时和过载 |
| `block_timeout_ms` | `BLOCK` 等待空位的单帧预算 | 默认 100 ms。0 表示等到有空位或订阅、进程关闭 |
| `fanout_wait_capacity` | 多个本地订阅共享接收路径时，每个 `BLOCK` 订阅额外允许等待的帧数 | 默认 8。设为 0 时恢复同步等待，慢订阅可能阻塞同话题的其他订阅 |
| `msg_size` | 提供 RTPS 初始缓存大小提示 | 写入时按实际序列化长度申请空间，较大的消息可以扩容 |

[通用 QoS 配置](config/qos_profile.h)默认为 `KEEP_LAST`、深度 2、`RELIABLE`、`VOLATILE`。显式创建 [`SubscriberConfig`](node/node_channel_impl.h) 时，其构造函数把历史深度设为 1。进程内同一话题复用 RTPS 读端。如果新订阅要求的可靠性或持久性与现有读端冲突，创建会失败。

最后一个本地监听者退出后，CMW 会回收该话题的 RTPS 读端。此时可以用不同的 QoS [重新订阅](tests/node_test.cpp)。若同一话题还有直接使用 `Transport` 的接收端，底层读端会继续服务它。通常退订时同步回收资源。在 Fast DDS 接收回调中关闭最后一个监听者时，由后台线程完成回收，避免等待当前回调自身结束。`Clear()` 会等待后台回收完成。

### 选择队列溢出策略

三种传输模式都通过 `SubscriberConfig` 在订阅端设置。只需要最新状态时使用 `KEEP_LATEST`，要保留已经排队的任务时使用 `DROP_NEWEST`。默认 `DROP_OLDEST` 在满队列时只淘汰最早的一个待处理样本。下面的记录节点选择 `BLOCK`，为每帧设置等待空位的时间上限。

```cpp
using namespace hnu::cmw;
auto recorder = CreateNode("recorder");
SubscriberConfig options;
options.channel_name = "/demo/range_mm";
options.transport_mode = config::SHM;
options.pending_queue_size = 32;
options.overflow_policy = OverflowPolicy::BLOCK;
options.block_timeout_ms = 100;
options.fanout_wait_capacity = 8;
auto sub = recorder->CreateSubscriber<std::uint64_t>(
    options, [](const std::shared_ptr<std::uint64_t>& mm) {
        std::cout << *mm << " mm\n";
    });
if (!sub) return false;

// 可以在运行中周期查询，也可以在 sub->Shutdown() 后读取最终统计。
const auto stats = sub->GetPendingQueueStats();
std::cout << "received=" << stats.received << " dequeued=" << stats.dequeued
          << " pending=" << stats.pending << " peak=" << stats.high_watermark
          << " blocked=" << stats.blocked << " dropped=" << stats.Dropped()
          << " waiting=" << stats.waiting << " overload=" << stats.dropped_overload
          << " timeout=" << stats.dropped_timeout << '\n';
```

**同一进程内有多个 Node 订阅同一话题时**，同模式、同消息类型的订阅共享接收路径。以记录和控制两个订阅为例，记录回调较慢，控制回调需要及时收到新帧。

- 只有记录订阅时，`BLOCK` 让接收线程同步等空位。控制订阅加入时，已经阻塞的投递也能转入记录订阅自己的等待队列。只剩一个订阅后，后续投递恢复同步等待。
- 多订阅时，记录订阅的待处理队列满后，接收线程把消息引用暂存在该订阅的等待队列，继续向控制订阅分发。协程取出一帧后，按顺序补入未超时的消息。首次出现限时等待时，该订阅才创建一个负责到期释放的线程，空闲时阻塞休眠，退订时回收。
- 等待超时记入 `dropped_timeout`，等待队列已满或无法启动计时线程时拒收当前帧，记入 `dropped_overload`。只影响这个订阅。配置 `block_timeout_ms = 0` 可取消超时，等待容量仍然生效。需要严格同步背压时可设置 `fanout_wait_capacity = 0`，存在循环依赖的回调应避免无限等待。
- 统计满足 `received = dequeued + pending + waiting + Dropped()`。`pending` 和 `high_watermark` 只计待处理队列，`waiting` 另计等待中的帧。退订时仍在两个队列中的消息记入 `dropped_shutdown`。

零拷贝订阅通过 `CreateZeroCopySubscriber(options, callback)` 创建。等待中的借用仍会占用共享块，耗尽共享块会限制发布端。隔离入队等待也需要有可用的调度线程执行快回调。可参考[同话题多订阅测试](tests/node_fanout_test.cpp)和[慢消费者隔离实验](doc/node_fanout.md)。

### 协程如何调度

[全局配置](conf/cmw.pb.conf)中的 `routine_num` 默认为 100，决定预分配的协程上下文数量。`default_proc_num` 默认为 **2 个 Classic 工作线程**。一个回调占用线程时，另一线程仍可执行其他就绪协程。单个订阅的回调始终串行。若多个回调同时阻塞，应按并发需求增加线程或给控制任务单独分组。

线程数按组确定。优先使用进程配置中该组的正整数 `processor_num`，未设置或为 0 时读取全局 `default_proc_num`，两者都未设置或为 0 时使用 2。没有配置组时自动创建默认组。多个组的线程数相加才是进程的 Classic 工作线程总数，传输、发现等后台线程另计。

Classic 在组内轮转分配新协程，优先选择空闲线程。**协程交给 Classic 后，始终在同一工作线程恢复**。每个线程独立维护优先级队列和定时器，同优先级按就绪顺序执行。一个回调长时间阻塞时，同一线程上的其他协程也会等待。延迟敏感的控制任务可单独分组。

订阅回调调用 `Yield()` 后重新排队，无需等下一帧。只有取不到消息时，订阅协程才进入数据等待。重复通知可以合并，`SleepFor` 按单调时钟计时。没有就绪任务和定时器时，线程阻塞等待通知。

调用 `RemoveTask()` 取消正在执行的任务时，通常会等目标协程返回或让出。协程取消自身，或者继续等待会形成[循环等待](tests/classic_scheduler_test.cpp)时，调度器标记目标停止后立即返回。目标在下一次让出时退出调度。此时调用方应保证仍在执行的回调所用的对象继续存活。

取消挂起的协程不会展开其调用栈。单路订阅和[多路融合](tests/data_fusion_test.cpp)由任务闭包持有当前消息，任务销毁时会释放框架持有的引用。用户回调中需要析构清理的资源应在让出前释放，或由协程栈外的对象管理。

Node 的 RTPS 任务名沿用 `节点名_话题名`。普通 SHM 和零拷贝 SHM 在末尾分别追加 `:shm`、`:shm_zero_copy`，以便在同一节点同时调度同名话题。

默认进程组名为 `<可执行文件名>_<进程号>`，与启动时所在目录无关。无法读取 `/proc/self/exe` 时使用 `cmw_default_<进程号>`。自定义调度时，在首次创建调度器之前调用 `GlobalData::Instance()->SetProcessGroup(...)`，并在 `$CMW_PATH/conf/` 下放置同名的 `.conf` 文件。当前只实现了 `classic` 策略。策略未指定时默认使用 Classic，指定 `choreography` 等未支持的策略时会输出警告并回退到 Classic。调度器工厂会先在当前目录的 `conf/` 下查找策略，Classic 从 `$CMW_PATH/conf/` 读取任务组，注意避免两处存在内容不同的同名配置。

[仿真配置](conf/robot_pipeline.conf)将三个任务放在同一组，分配一个使用 `SCHED_OTHER` 策略的工作线程。Classic 的协程优先级范围为 0 到 19，优先执行已就绪且数值较大的任务。

| 任务名 | 职责 | 协程优先级 |
| --- | --- | --- |
| `perception` | 判断前方是否有障碍物 | 4 |
| `planner` | 计算目标速度 | 8 |
| `controller` | 限速并生成控制指令 | 12 |

这些数值决定多个协程同时就绪时的选择顺序。控制任务依赖规划结果，只有输入到达后才能执行。协程采用协作式调度，已经运行的回调需要返回或主动让出执行权。长时间阻塞的 I/O 会占用工作线程，也会推迟同组其他任务。

### Classic 工作线程的 CPU 绑定与调度策略

在进程配置的 `scheduler_conf.classic_conf.groups` 数组中，可以为控制任务设置独立的线程组。下面的示例假定当前 Linux 环境允许使用 CPU 1 和 3。先运行 `taskset -pc $$` 查看当前线程可用的 CPU，再按部署环境修改编号。

```json
{
  "name": "control",
  "processor_num": 2,
  "affinity": "1to1",
  "cpuset": "1,3",
  "processor_policy": "SCHED_OTHER",
  "processor_prio": 0,
  "tasks": [{ "name": "controller", "prio": 12 }]
}
```

- `range` 让组内所有工作线程共享整个 CPU 集合。省略 `affinity` 且指定 `cpuset` 时也按此处理。留空 CPU 集合时继承创建线程的绑定。
- `1to1` 按 `cpuset` 顺序逐个绑定。上例两个工作线程分别绑定到 CPU 1 和 3。支持 `0-2,5` 这样的范围，重复编号按首次出现顺序去重。不同 CPU 数少于线程数时，整组保留继承的绑定并告警。无效列表不会部分应用。
- `process_level_cpuset` 设置创建调度器的线程及其后续新线程继承的 CPU 集合。已经运行的其他线程不受影响。应用绑定后会读回实际掩码，如果内核只接受了部分 CPU，会告警并尝试恢复原掩码。
- `processor_policy` 和 `processor_prio` 控制 Linux 工作线程。留空策略时保持系统默认值。`SCHED_OTHER` 使用 nice 值（−20 到 19），`SCHED_FIFO`、`SCHED_RR` 使用系统允许的实时优先级。实时设置超出权限时保留原策略并记录失败原因。可用 `ps -L -p <PID> -o tid,cls,rtprio,ni,psr` 检查线程策略，用 `taskset -pc <TID>` 核对允许的 CPU 集合。协程的 `tasks[].prio` 仍只在组内生效。

### 异步任务队列与过载处理

使用 [`Async` 和 `AsyncFor`](task/task.h) 提交独立任务。工作协程数沿用 Classic 首组的线程数。全局 [`scheduler_conf.async_queue_capacity`](conf/cmw.pb.conf) 默认是 1000，只统计尚未开始的任务。容量必须是正整数，零值、负数、小数和超出 `uint32_t` 范围的值会导致配置加载失败。该配置与各个订阅的 `pending_queue_size` 相互独立。

```cpp
#include <cmw/task/task.h>
#include <iostream>

// 在 Init() 成功后，由普通线程提交并读取结果。
void RunAsyncExample() {
    using namespace hnu::cmw;
    auto result = AsyncFor(std::chrono::milliseconds(20), [](int n) { return n * 2; }, 21);
    try {
        std::cout << result.get() << '\n';
    } catch (const AsyncTaskError& error) {
        if (error.code() == AsyncError::QUEUE_FULL) std::cerr << "队列已满\n";
        if (error.code() == AsyncError::TIMEOUT) std::cerr << "等待入队超时\n";
        if (error.code() == AsyncError::SHUTDOWN) std::cerr << "服务关闭，任务未完成\n";
    }
    const auto stats = GetAsyncQueueStats();
    std::cout << "pending=" << stats.pending << " peak=" << stats.high_watermark
              << " rejected=" << stats.rejected_full << " timeout=" << stats.timed_out << '\n';
}
```

- `Async(...)` 保留原来的调用方式。满队列时立即返回已就绪的 `future`，调用 `get()` 可读到 `QUEUE_FULL`。用户函数抛出的异常仍按原类型传给调用方。
- `AsyncFor(timeout, ...)` 在普通线程上最多等待指定时间获取空位。这个时间只限制入队等待，执行时长由任务本身决定。超时为零或负数时立即尝试一次。协程内队列已满时始终返回 `QUEUE_FULL`，避免占住负责取任务的线程。不要在工作协程中同步等待同一组还没执行的任务。
- 首次查询统计也会初始化工作协程。提交成功时至多通知一个空闲协程。每完成一个任务，工作协程会主动让出执行权。快照满足 `submitted = accepted + waiting + rejected_full + timed_out + rejected_shutdown` 和 `accepted = pending + running + completed + cancelled`。其中 `completed` 包含用户代码已执行并抛出异常的任务，`running` 包含已开始但暂时挂起的任务。
- 请从外部线程调用 `Clear()`。关闭时会唤醒等待提交的线程，取消排队中和已挂起的任务，相关 `future` 返回 `SHUTDOWN`。正在执行的同步代码需要返回或主动让出，长期阻塞会推迟关闭。取消挂起协程时不会展开用户栈，必要的清理工作应在关闭前完成。异步任务内直接关闭自己的任务池或调用 `Clear()` 会抛出 `std::logic_error`，可从该任务的 `future` 获取。

## 测试与性能评估

本机 AArch64 Release 构建通过全部 71 项测试，包含新增的 3 项慢消费者基准测试。此前 [v0.1.1 的 x86-64 GitHub Actions](https://github.com/xubenshan/cmw/actions/runs/50651915403) 通过当时的 68 项测试。

### 同话题慢消费者隔离

同一进程中的控制节点和录像节点订阅另一个进程发布的零拷贝图像，帧大小为 4 MiB，频率为 30 Hz。录像回调每 10 帧停顿 120 ms，控制回调只需要最新帧。两组仅改变录像订阅的 `fanout_wait_capacity`。

| 录像订阅等待容量 | 控制收到 / 发送 | 控制按期率 | 控制回调入口 P99 | 录像收到 / 发送 |
| --- | ---: | ---: | ---: | ---: |
| 0，同步等待 | 593 / 600 | 90% | 56.038 ms | 600 / 600 |
| 8，独立等待队列 | 600 / 600 | **100%** | **1.092 ms** | 600 / 600 |

P99 从填完图像到进入控制回调，取五轮中位数。按期率以全部计划帧为分母，要求控制回调最晚在下一帧计划发送时刻进入。等待队列有容量和超时限制，慢端停顿更久时仍可能丢帧。详见[三组停顿时间对照及原始数据](doc/node_fanout.md)。

```bash
python3 benchmark/compare_node_fanout.py --repeat 5 -o build/fanout.csv
```

### v0.1.1 完整 Node 链路复测

同一台 AArch64 主机上，发布与订阅各运行在一个进程中，以 **30 Hz** 发送 **4 MiB** 消息。每种方式测 5 轮，每轮预热 32 帧后统计 120 帧。完成延迟从发布端开始写入到订阅回调校验完全部数据，表中 P50 和 P99 分别取五轮中位数。

| 通信方式 | 收到 / 尝试发送 | 按时交付率 | 完成 P50 | 完成 P99 |
| --- | ---: | ---: | ---: | ---: |
| RTPS | 600 / 600 | 97.67% | 2.863 ms | 15.218 ms |
| 普通 SHM | 600 / 600 | 100% | 1.575 ms | 2.151 ms |
| 零拷贝 SHM | 600 / 600 | 100% | **0.642 ms** | **1.098 ms** |

三种方式均收齐全部消息。RTPS 有 14 帧未能在下一帧计划发送前完成校验。零拷贝 SHM 的 P50 比普通 SHM 低 **59.2%**，但五轮中最高的 P99 为 8.116 ms，高于普通 SHM 的 2.429 ms。

[复测方法与逐轮分析](doc/stability_regression.md#v011-同机跨进程复测) · [15 轮原始记录](doc/results/stability/v0.1.1.csv) · [汇总表](doc/results/stability/v0.1.1-summary.csv)

### 测试报告索引

| 要回答的问题 | 测量范围 | 报告与复测 |
| --- | --- | --- |
| 并发与通信问题修复后，延迟有何变化？ | 6 项专项回归、Release 全量测试、1 KiB 和 4 MiB 跨进程对照 | [稳定性回归与性能复测](doc/stability_regression.md#v010-历史对照) |
| 三种通信方式经过完整 Node 后，哪种更适合图像或控制消息？ | 跨进程发布、传输、订阅排队、协程调度和回调校验 | [三种模式对照](doc/node_benchmark.md) · [复测命令](#测量-node-端到端性能) |
| 队列满了会丢哪一帧？ | 四种溢出策略、回调序号与队列计数 | [队列实验](doc/node_queue.md) · [策略配置](#选择队列溢出策略) |
| 录像停顿会不会拖慢同话题的控制回调？ | 双进程 Node 一发两订，比较快端按期率、入口 P99 和慢端超时 | [慢消费者隔离实验](doc/node_fanout.md) · [复测命令](doc/node_fanout.md#如何复测) |
| 工作线程数量如何影响 CPU 占用和延迟？ | 空闲、定时唤醒与两种消息负载 | [Classic 对照](doc/classic_scheduler.md) · [复测命令](#测量-classic-调度开销) |
| 去掉 Node 队列与协程调度后，传输本身耗时多少？ | 从底层发送到接收回调，包含 SHM 混合负载和大消息测试 | [传输实验](doc/transport_benchmark.md) · [复测命令](#测量传输性能) |

各报告中的数据对应实验当时的版本与配置。比较延迟前请先核对交付率、消息大小、队列深度与工作线程数。[原始数据与汇总表](doc/results/)可用于复核。

### 运行回归测试

```bash
ctest --test-dir build --output-on-failure
ctest --test-dir build -R 'context_pool_concurrent|classic_resume|subscriber_yield|blocker_reentrant|data_fusion|rtps_metadata' --output-on-failure
ctest --test-dir build -R '^node_|robot_pipeline' --output-on-failure
ctest --test-dir build -R 'rtps|topology' --repeat until-fail:10 --output-on-failure
```

| 测试范围 | 主要检查内容 |
| --- | --- |
| 日志 | [并发写入与轮转](tests/logger_test.cpp)检查多线程写入、级别过滤和同秒多次轮转后的记录完整性 |
| 序列化与协程 | 数据往返、异常输入、协程主动让出和停止后的状态检查 |
| 异步任务 | [任务队列回归](tests/async_queue_test.cpp)覆盖容量 1000 和 4、并发提交、超时、关闭取消、首次提交与关闭竞争、用户异常和统计核对 |
| 协程与订阅回调 | [上下文并发借还](tests/context_pool_test.cpp)、[同线程恢复](tests/classic_resume_test.cpp)、[单帧回调主动让出](tests/subscriber_yield_test.cpp)、[回调内退订](tests/blocker_test.cpp)和[四路数据融合](tests/data_fusion_test.cpp) |
| Classic 调度 | [调度器回归](tests/classic_scheduler_test.cpp)覆盖通知与挂起交错、并发唤醒、分组隔离、优先级、定时器、同名任务重建和关闭。[线程配置测试](tests/scheduler_affinity_test.cpp)读回实际绑定、调度策略和优先级 |
| SHM | [队列测试](tests/shm_queue_test.cpp)覆盖满队列、扩容、异常退出后重开和多写多读。[收发测试](tests/shm_delivery_test.cpp)覆盖跨进程慢读者、读者崩溃、同一发送端并发写入和晚加入 |
| SHM 零拷贝 | [借用生命周期](tests/shm_zero_copy_test.cpp)覆盖取消、跨回调持有、乱序归还、扩容和两种模式共存。[跨进程测试](tests/shm_zero_copy_process_test.cpp)逐帧核对共享段 ID、偏移与图像内容，检查异常退出后的恢复 |
| SHM 回调隔离 | [阻塞与退订测试](tests/shm_dispatch_isolation_test.cpp)检查慢通道满队列时其他通道仍能交付、解除阻塞后按序恢复、退订及关闭 |
| RTPS | [业务序号、身份与通道 ID](tests/rtps_metadata_test.cpp)、跨进程传输、包含零字节的载荷、超时和提前退出。另测序列化后为 254 / 255 / 256 字节的边界样本，可靠模式另测 1 MiB 和 4 MiB 混合突发、接收阻塞、发送超时与恢复 |
| 拓扑与 QoS | 新旧发现消息格式、跨进程加入与离开、可靠性和持久性映射、晚加入者历史回放 |
| Node 通信 | [配置解析与异常输入](tests/node_config_test.cpp)、[三种模式共存及订阅生命周期](tests/node_transport_test.cpp)、[跨进程双向发现与零拷贝槽位校验](tests/node_transport_process_test.cpp) |
| 节点与仿真 | RTPS 和普通 SHM 的双订阅者交付、退出后的拓扑变化、完整避障流程和协程优先级 |
| 订阅队列 | [三种模式的四种队列策略](tests/node_queue_test.cpp)、精确丢弃统计、超时、退出唤醒和零拷贝借用归还。[同话题多订阅测试](tests/node_fanout_test.cpp)检查快慢订阅隔离、动态切换和等待队列溢出 |
| 基准程序 | 统计逻辑、参数校验、同进程与跨进程收发、回环地址上独立启动收发两端、三种传输模式的 Node 端到端交付 |

`BUILD_TESTING` 和 `CMW_BUILD_BENCHMARKS` 默认开启。设置 `-DCMW_BUILD_BENCHMARKS=OFF` 后仍可运行核心测试。可选的 `-DCMW_BUILD_ROS2_BENCHMARK=ON` 需要同时开启基准构建，并安装支持 C++17 的编译器、`rclcpp`、`std_msgs` 和 `rmw_fastrtps_cpp`。

### 测量 Classic 调度开销

[Classic 调度器优化与实测](doc/classic_scheduler.md)对照旧版和新版各自使用 16、2 个工作线程时的开销，并给出三种通信模式的跨进程结果、原始数据和复测命令。可单独观察空闲和定时唤醒的开销。

```bash
export CMW_PATH="$PWD"
./build/cmw_benchmark_classic --duration-ms 1500 --idle-tasks 8
./build/cmw_benchmark_classic --duration-ms 1500 --idle-tasks 8 --timer-us 500
```

### 测量 Node 端到端性能

[Node 基准及实测结果](doc/node_benchmark.md)覆盖两进程之间的发布、传输、订阅排队、协程调度和用户回调。三种模式都逐帧生成并校验全部业务字节。比较定频延迟时同时查看按时交付率，比较不限速吞吐时同时查看接收数。

```bash
export CMW_PATH="$PWD" CMW_IP=127.0.0.1
./build/cmw_benchmark_node shm_zero_copy --size 4194304 --rate 30 --count 120 --pending 32 --strict
python3 benchmark/compare_node.py --repeat 5 -o build/node.csv
```

批量脚本保存逐轮数据和 `build/node-summary.csv`。可用 `--suite paced`、`--suite burst` 或 `--suite default` 分别测定频、连续发送或默认队列深度。默认使用独立进程，三种模式逐组轮换运行。请使用新的输出文件名。

### 测量传输性能

```bash
export CMW_PATH="$PWD"
./build/cmw_benchmark_serialize
./build/cmw_benchmark_transport shm --mode process --size 1024 --rate 100 --count 100 --strict
./build/cmw_benchmark_transport rtps --mode process --size 1024 --rate 100 --count 100 --strict
python3 benchmark/run_transport_matrix.py --output build/transport.csv
python3 benchmark/compare_shm.py --output build/shm-pairs.csv
./build/cmw_benchmark_shm_mixed --seconds 2 --delay-ms 25
```

- [SHM 混合负载测试](doc/transport_benchmark.md#shm-混合负载与回调隔离)同时发送 30 Hz 图像和 100 Hz 控制消息，观察图像处理耗时变化对控制消息 P99 延迟和超出 10 ms 的比例有何影响。
- [SHM 成对测试](doc/transport_benchmark.md#普通-shm-与零拷贝对比)在两条路径中逐帧生成和完整校验相同的业务载荷，输出每次测量和 5 轮中位数。
- 序列化基准报告一次编码和解码往返的 P50、P99 和最大耗时。
- 传输基准直接调用 `Transport`，测量从发布到接收回调的耗时。`process` 表示收发位于两个进程，`local` 表示位于同一进程。两者都不包含完整的 `Node` 订阅协程路径。
- 批量脚本默认运行 10 组，添加 `--full` 可运行 240 组。输出文件必须是新文件，再次运行时请换一个文件名。

**先检查交付情况，再比较延迟。** CSV 的 `run_status` 表示程序是否执行成功，`delivery_status` 表示消息是否完整交付。`expected` 为发送数乘以消费者数，`received` 按消费者和序号去重。还应检查 `lost`、`duplicates` 和 `out_of_order`。延迟分位数只统计有效交付的样本。单次运行加上 `--strict`，遇到丢失、重复或乱序会返回非零状态。

### 大消息传输与背压

一条 4 MiB 消息会被拆成许多 RTPS 分片。接收端如果缺少分片，就需要从发送端补齐。旧版在写入第 3 条消息时会直接移除深度为 2 的窗口中最早的一条，即使接收端还没有确认它。发送端失去了重传所需的数据，延长接收等待时间也无法恢复这条消息。

当前的 `RELIABLE + KEEP_LAST` 写端在窗口满时先等待最早一条消息的 RTPS 确认。**等待空位的预算为 1 秒**。如果超时，旧消息保留，新消息没有入队，`Transmit()` 或 `Publish()` 返回 `false`。持续过载时实际发送速率可能下降。调用方应检查返回值，并根据消息是否仍然有效决定后续处理。这个预算不包含锁竞争、序列化和同步发送时间。

下表来自 Ubuntu 24.04、AArch64、Fast DDS 2.14.6 的 Release 构建。收发端位于同机不同进程，目标频率为 100 Hz，历史深度为默认值 2，单个消费者，发送结束后最多等待 1 秒。短测每种载荷独立运行 3 次，每次 20 条，表中合并统计有效交付数。修复前的版本为 `14e77ea`。

| 业务载荷 | 修复前短测 | 修复后短测 | 修复后连续发送 |
| --- | --- | --- | --- |
| 1 MiB | 38 / 60 | 60 / 60 | 1,000 / 1,000 |
| 4 MiB | 10 / 60 | 60 / 60 | 1,000 / 1,000 |

```bash
export CMW_PATH="$PWD"
for size in 1048576 4194304; do
  for count in 20 20 20 1000; do
    ./build/cmw_benchmark_transport rtps --mode process \
      --size "$size" --count "$count" --rate 100 --depth 2 --strict
  done
done
ctest --test-dir build -R 'transport_rtps_(large_burst|backpressure)' --output-on-failure
```

这些数据只代表本机测试条件。RTPS 确认覆盖已匹配读端的传输状态，无法证明订阅协程已经执行，也无法保证晚加入的订阅者收到所有历史数据。原理、调优代价、慢消费者实验、跨机时钟要求和 ROS 2 对照步骤见[通信基准指南](doc/transport_benchmark.md)。

## 常见问题

| 现象 | 排查方法 |
| --- | --- |
| 编译时找不到 `cmw/...` | 检查源码目录是否名为 `cmw`，以及接入工程是否链接了 `cmw` 目标 |
| 找不到 Fast DDS 头文件或链接库 | 核对 `FASTDDS_PREFIX` 和 `build/CMakeCache.txt` 中实际找到的头文件与库。切换安装来源时，使用新的构建目录重新配置 |
| 仿真提示设置 `CMW_PATH` | 在源码根目录执行 `export CMW_PATH="$PWD"`，确认 `conf/cmw.pb.conf`、`conf/robot_pipeline.conf` 均可读取 |
| 能查到订阅者，首条消息却没有收到 | 检查 DDS 匹配与 QoS，先用可重复的探测消息验证回调，再发送正式数据 |
| 低频正常，高频出现跳帧 | 先对照帧号与 `GetPendingQueueStats()` 的丢弃分类，再逐项调整发布频率、DDS 历史深度和订阅待处理队列。SHM 应检查 `Transmit()` 的返回值和发送耗时，确认慢消费者是否导致写入超时 |
| 同机可通信，跨机收不到 | RTPS 默认使用 `127.0.0.1`。在两端分别把 `CMW_IP` 设为各自可达的网卡地址，检查网络能否传递发现流量与业务数据。回环测试只验证本机收发 |

## 源码导航

想跟踪一次真实调用，可以从 [Node 双订阅者测试](tests/node_test.cpp) 的 `CheckNodeDelivery()` 开始，在 `Publisher::Publish`、`PendingQueue::Push`、`PendingQueue::TryFetch` 和用户回调处设置断点。对照当前线程和帧号，能看出消息何时从接收线程交给调度线程。

| 想了解的问题 | 关键实现 | 验证或扩展阅读 |
| --- | --- | --- |
| 进程如何启动、加载配置 | [Init / Clear](init.cpp) · [GlobalData](common/global_data.cpp) · [配置解析](config/conf_parse.cpp) | [全局配置](conf/cmw.pb.conf) · [配置测试](tests/node_config_test.cpp) |
| 节点如何选择通信方式 | [Node](node/node.h) · [模式解析](node/transport_mode.h) · [Publisher](node/publisher.h) · [Subscriber](node/subscriber.h) | [三种模式共存](tests/node_transport_test.cpp) |
| 如何发现节点和话题 | [TopologyManager](discovery/topology_manager.h) · [ChannelManager](discovery/specific_manager/channel_manager.cpp) · [拓扑图](discovery/container/graph.cpp) | [拓扑测试](tests/topology_test.cpp) · [设计说明](doc/topology.md) |
| 消息怎样编码和解码 | [DataStream](serialize/data_stream.h) · [Serializable](serialize/serializable.h) | [序列化测试](tests/data_stream_test.cpp) · [设计说明](doc/serialize.md) |
| RTPS 如何保留待确认的分片数据 | [Transport](transport/transport.h) · [可靠写端](transport/rtps/serialized_writer.cpp) · [接收分发](transport/dispatcher/rtps_dispatcher.cpp) | [RTPS 行为测试](tests/rtps_behavior_test.cpp) · [大消息与背压](#大消息传输与背压) |
| SHM 何时能复用数据块 | [共享队列](transport/shm/shm_queue.cpp) · [借用与归还](transport/shm/zero_copy.cpp) · [通道分发](transport/dispatcher/shm_dispatcher.cpp) | [跨进程零拷贝测试](tests/shm_zero_copy_process_test.cpp) · [借用接口](doc/shm_zero_copy.md) |
| 如何隔离快慢订阅者 | [接收端复用](node/subscriber_base.h) · [待处理队列](data/pending_queue.h) · [历史缓存](blocker/blocker.h) | [多订阅测试](tests/node_fanout_test.cpp) · [隔离基准](benchmark/node_fanout_benchmark.cpp) · [性能报告](doc/node_fanout.md) |
| 如何从一个或多个输入取数 | [DataDispatcher](data/data_dispatcher.h) · [DataVisitor](data/data_visitor.h) · [AllLatest](data/all_latest.h) | [仿真中的单路取数](demo/robot_pipeline.cpp)。多路组合由首路触发，取其余输入的最新值 |
| 谁负责选择和恢复协程 | [Classic](scheduler/policy/scheduler_classic.cpp) · [调度上下文](scheduler/policy/classic_context.cpp) · [CRoutine](croutine/croutine.cpp) · [CPU 绑定](scheduler/common/pin_thread.cpp) | [调度测试](tests/classic_scheduler_test.cpp) · [调度性能](doc/classic_scheduler.md) |
| 异步任务如何排队和退出 | [Async 接口](task/task.h) · [TaskManager](task/task_manager.cpp) | [任务队列测试](tests/async_queue_test.cpp) |
| 如何复现性能实验 | [Node 基准](benchmark/node_benchmark.cpp) · [传输基准](benchmark/transport_benchmark.cpp) · [批量脚本](benchmark/compare_node.py) | [实验原始数据](doc/results/) · [指标定义](doc/transport_benchmark.md) |

**基础设施与扩展。** [base](base/) 提供并发容器、锁和对象池，[time](time/) 与 [log](log/) 提供时间和日志工具。[class_loader](class_loader/) 提供动态库加载工具。[component](component/) 中的组件接口尚未接入默认运行流程。[event](event/) 的性能事件记录默认关闭，[sysmo](sysmo/) 的调度巡检也需要单独启用。

[↑ 返回项目架构](#项目架构)
