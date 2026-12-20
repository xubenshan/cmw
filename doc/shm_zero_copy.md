# SHM 端到端零拷贝通信

CMW 提供两条同机共享内存路径。已有的 `OptionalMode::SHM` 支持序列化对象。新增的 [ZeroCopyTransmitter 和 ZeroCopyReceiver](../transport/shm/zero_copy.h) 让发布者在共享内存中生成业务载荷，订阅者直接读取同一个物理块。在 [Node 层](../README.md#如何使用-shm-零拷贝)可直接用 `CreateZeroCopyPublisher` 和 `CreateZeroCopySubscriber`。下文展示同一机制在底层 Transport 的用法。

| 环节 | 普通 SHM | 零拷贝 SHM |
| --- | --- | --- |
| 生成消息 | 应用创建本地 C++ 对象 | 应用按字节数借用共享块，直接填充 |
| 发布 | `DataStream` 编码后复制到共享块 | 写入长度和 `MessageInfo` 后发布位置 |
| 接收 | 复制到本地，每个订阅回调解码 | 共享同一个只读借用，允许跨线程保留 |
| 归还数据块 | 各进程完成本地复制 | 各进程都释放该块最后一份读借用 |
| 数据布局 | 支持项目的序列化协议 | 同 ABI 固定布局对象或约定格式的连续字节 |

这里的端到端范围从发送者获得可写地址到接收回调读取载荷。队列仍会写入长度、发送者 ID、备用 ID 和序号等少量元数据，并在进程内管理借用对象。若相机 SDK 先输出到独立缓冲区，再由应用复制进借用区，前面这次拷贝依然存在。驱动 DMA、GPU 显存和跨机器传输不在此范围内。

## 直接生成一张深度图

下面的 C++14 示例用模拟数据填充 640 × 480 的深度图。订阅者保留一份只读借用，主线程在回调返回后仍可读取。发送端与接收端也可以分别运行在两个进程中，只需让双方使用相同的消息定义和通道名。

```cpp
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <utility>
#include <unistd.h>

#include <cmw/common/global_data.h>
#include <cmw/init.h>
#include <cmw/transport/transport.h>

struct DepthImage {
    uint32_t width;
    uint32_t height;
    uint16_t depth_mm[480][640];
};

bool Run() {
    using namespace hnu::cmw;
    using Frame = std::shared_ptr<const transport::ReadableLoan>;
    config::RoleAttributes attr{};
    attr.channel_name = "/camera/depth/demo/" + std::to_string(getpid());
    attr.channel_id = common::GlobalData::RegisterChannel(attr.channel_name);
    auto* bus = transport::Transport::Instance();

    std::promise<Frame> first;
    auto ready = first.get_future();
    auto rx = bus->CreateZeroCopyReceiver(attr,
        [&first](const Frame& frame, const transport::MessageInfo&,
                 const config::RoleAttributes&) { first.set_value(frame); });
    auto tx = bus->CreateZeroCopyTransmitter(attr);
    if (!rx || !tx) return false;

    auto loan = tx->Loan(sizeof(DepthImage));
    if (!loan) return false;
    auto* image = loan.Construct<DepthImage>();
    if (!image) return false;
    image->width = 640;
    image->height = 480;
    for (auto& row : image->depth_mm) {
        for (auto& pixel : row) pixel = 1200;
    }
    if (!tx->Publish(std::move(loan))) return false;

    // 从这里开始不再使用 image 或任何先前保存的写指针。
    if (ready.wait_for(std::chrono::seconds(2)) != std::future_status::ready) return false;
    auto frame = ready.get();
    rx.reset();
    const DepthImage* view = frame->As<DepthImage>();
    if (!view || view->width != 640 || view->height != 480) return false;
    std::cout << view->depth_mm[240][320] << " mm\n";
    return view->depth_mm[240][320] == 1200;
}

int main() {
    if (!hnu::cmw::Init("depth_loan_demo")) return 1;
    const bool ok = Run();
    hnu::cmw::Clear();
    return ok ? 0 : 1;
}
```

示例只发一帧，故用一次性 `promise`。跨进程运行时请将示例中带进程号的测试通道换成双方一致的固定值，例如 `/camera/depth/v1`，先启动订阅端。需要连续发送时，每帧重新借用，回调把智能指针交给有界工作队列或当场处理。

### 变长数据

当图像或点云长度变化时，按实际总长度调用 `Loan(bytes)`，检查返回值后直接写 `loan.data()`。可以使用双方约定的固定长度头部，后面紧跟像素或点数组。头部只保存长度、维度或相对偏移。接收端先检查 `frame->size()` 能容纳头部，然后验证偏移和数据长度在本帧内部。对可能未对齐的头字段使用 `memcpy` 读写几个字节即可，无须复制图像本体。见[基准收发代码](../benchmark/cmw_endpoints.h)。

## 借用和归还规则

- **写入**。每个发送端只允许一个未提交借用，重复借用立即失败。写借用只能移动。取消时调用 `Cancel()` 或直接离开作用域，未提交内容不会对读端可见。只有原始发送端能发布该借用。自动编号从 1 开始，也可以传入自定义 `MessageInfo`。
- **初始化**。共享块会重复使用，借用时不会清零。必须初始化所有要发布的字段和可见字节。固定布局接口只接受对齐要求不超过 64 字节的平凡标准布局类型，并检查长度。类型检查无法发现结构体内部的指针，也无法区分等长的不同结构。两端须事先约定类型、版本、字节序和 ABI，禁止传递地址、虚函数、动态容器和进程私有句柄。
- **读取**。接收进程将数据段映射为只读。同进程的多个回调共享一份 `std::shared_ptr<const ReadableLoan>`。要延后处理，应按值保存智能指针，单独保存 `data()`、`As<T>()` 的返回值或回调参数引用会造成悬空访问。读借用可比订阅端对象活得更久。
- **背压**。每个通道有一个写入预留，同通道其他发送端须等待其发布或取消。单次借用等待预算为 1 秒，队列满、需要扩容或有其他写端占用时可能返回空借用。用户取得借用之后不会被强制收回。耗时采集或长时间占用最旧读借用会推迟后续消息。建议缩短持有时间并显式处理借用失败。
- **容量与部署**。每次借用 1 B 到 32 MiB，通道按 [ShmConf](../transport/shm/shm_conf.cpp) 分档，最多 64 个活动读端槽位。同一用户、相同主机 IP 配置、相同 Linux IPC 命名空间和同一 `/dev/shm` 是共享前提。先完成 `fork()` 再创建端点，避免子进程继承锁。普通和零拷贝端点使用独立的控制区名称，同名话题可以共存，互不转发。

## 如何防止提前覆盖

[共享队列](../transport/shm/shm_queue.cpp)沿用原有容量、已发布位置和读进度控制。写端通过 Linux OFD 记录锁预留下一块。填充期间释放管理订阅关系的文件锁，其他进程仍可加入和注销。提交使用 release 更新已发布位置，读端用 acquire 确认帧已写完。取消、析构或进程异常退出都会释放对应的写预留。

读端分别记录已经交给回调的位置和最早尚未归还的位置。假设已发出第 1、2、3 帧，工作线程先归还第 2 帧，写端仍须保护第 1 帧。归还第 1 帧时可以连续跨过前两帧，继续保护第 3 帧。读端只有在最后一个使用者释放该帧时才更新归还状态。所有接收进程的未读消息和在用借用都排空后才能切换到更大的数据段。读进程异常退出后，内核释放记录锁，发送端能回收失效的读位置。若所有进程都被强制终止，资源可能保留到同名通道再次打开。

## 验证和性能测量

```bash
ctest --test-dir build -R 'shm_zero_copy' --output-on-failure
python3 benchmark/compare_shm.py --repeat 5 -o build/loan-comparison.csv
```

[生命周期测试](../tests/shm_zero_copy_test.cpp)检查取消、越界、乱序归还、读借用跨端点存活、扩容等待和旧接口共存。[多进程测试](../tests/shm_zero_copy_process_test.cpp)逐帧对比发送端与接收端的共享段 ID、相对偏移和图像内容，并模拟进程在同时持有读写借用时异常退出。两边的虚拟地址可以不同。

[基准说明](transport_benchmark.md#普通-shm-与零拷贝对比)给出了测量口径和批量测试参数。建议重点关注大消息的每帧 CPU 耗时和 P99 延迟。短消息的借用管理和跨进程锁开销可能超过节省的拷贝成本。

### 一次 ARM64 实测

Ubuntu 24.04、ARM64、C++14、Release 构建。两条路径使用相同的逐帧图案和逐字节验证。表内取 5 次运行各指标的中位数，均为跨进程、单消费者、不限速。P99 包括生成载荷、等待空位、排队及接收校验。CPU 时间是每次有效投递消耗的收发进程 CPU 时间之和。

| 业务载荷 | 每轮发送 | 普通 SHM 条/秒 | 零拷贝条/秒 | 吞吐比 | P99 毫秒，普通 → 零拷贝 | CPU 微秒，普通 → 零拷贝 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 50,000 | 1,023,525 | 785,166 | 0.77× | 0.207 → 0.215 | 1.50 → 1.73 |
| 1 KiB | 30,000 | 853,309 | 729,653 | 0.86× | 0.217 → 0.240 | 1.89 → 1.96 |
| 64 KiB | 4,000 | 99,414 | 188,092 | 1.89× | 1.330 → 0.344 | 19.25 → 9.60 |
| 1 MiB | 600 | 5,956 | 14,975 | 2.51× | 5.643 → 0.776 | 306.18 → 124.46 |
| 4 MiB | 240 | 1,167 | 2,993 | 2.57× | 25.390 → 2.677 | 1,502.82 → 598.10 |

全部 10 种工作负载、两条路径、每条路径 5 次，共 100 次运行。有效投递 876,000 次，与预期一致，未观察到漏收、重复、乱序或无效载荷。对 4 MiB 消息限制为 100 Hz 后，双方都接近目标频率，P99 从 3.970 ms 降至 2.921 ms。此时延迟差距小于不限速场景，因为排队较少。这些数据用于解释本机的取舍，不能直接外推到其他硬件或真实相机驱动。
