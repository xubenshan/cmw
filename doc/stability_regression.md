# 稳定性回归与 Node 性能复测

## v0.1.1 同机跨进程复测

[版本 v0.1.1（`8f8da47`）](https://github.com/xubenshan/cmw/tree/v0.1.1) · [15 轮原始记录](results/stability/v0.1.1.csv) · [三种模式汇总](results/stability/v0.1.1-summary.csv) · [基准程序](../benchmark/node_benchmark.cpp) · [复测脚本](../benchmark/compare_node.py)

本次用 **4 MiB、30 Hz** 模拟同机传感器大帧传输，比较从发布端生成数据到订阅回调完成校验的耗时。三种方式各交付 **600 / 600 帧**。在这批样本中，零拷贝 SHM 的典型延迟最低，普通 SHM 的各轮 P99 波动最小。

### 交付和延迟

| 通信方式 | 按时帧数 / 尝试帧数 | 按时交付率 | 完成 P50 | 完成 P99 | 各轮 P99 范围 |
| --- | ---: | ---: | ---: | ---: | ---: |
| RTPS | 586 / 600 | 97.67% | 2.863 ms | 15.218 ms | 3.685–61.487 ms |
| 普通 SHM | 600 / 600 | 100% | 1.575 ms | 2.151 ms | 1.866–2.429 ms |
| 零拷贝 SHM | 600 / 600 | 100% | 0.642 ms | 1.098 ms | 1.015–8.116 ms |

三种方式各测 5 轮，合计 15 轮、1,800 帧，未发生发送失败、队列丢弃、漏收、重复、乱序或内容校验错误。每轮分别计算完成延迟的 P50 和 P99，再对同一模式的五个 P50、五个 P99 分别取中位数。交付率和按时交付率按每种方式的总尝试帧数计算。

**逐轮完成 P99（毫秒）**

| 通信方式 | 第 1 轮 | 第 2 轮 | 第 3 轮 | 第 4 轮 | 第 5 轮 |
| --- | ---: | ---: | ---: | ---: | ---: |
| RTPS | 3.685 | **61.487** | 14.261 | 21.299 | 15.218 |
| 普通 SHM | 2.429 | 2.010 | 1.866 | 2.218 | 2.151 |
| 零拷贝 SHM | 1.098 | 1.040 | 1.239 | **8.116** | 1.015 |

- **RTPS 的 14 帧超期全部集中在第 2 轮。** 该轮最慢一帧耗时 129.170 ms，最终 120 帧均完成校验。只看交付率会漏掉这次延迟波动。
- **零拷贝 SHM 的完成 P50 比普通 SHM 低 59.2%，比 RTPS 低 77.6%。** 比例按原始纳秒值计算。第 4 轮零拷贝 SHM 的 P99 升至 8.116 ms，高于普通 SHM 五轮中的最高值 2.429 ms。对偶发停顿敏感的应用还需要更长时间的测试。

### 测试条件与统计口径

- **运行环境**　Ubuntu 24.04，AArch64，6 个逻辑 CPU。每轮在同一台机器上启动独立的发布和订阅进程，脚本设置 `CMW_IP=127.0.0.1`，按轮次轮换三种方式的测试顺序。每个进程使用 2 个 Classic 工作线程，订阅队列深度为 32，溢出策略为 `DROP_OLDEST`，RTPS 写端历史深度为 2。
- **样本**　每轮预热 32 帧，再统计 120 帧。逐轮 CSV 每行记录一次运行的计数和分位数。发现探测和预热帧均不计入 1,800 帧。
- **完成延迟**　从发布端实际开始填充载荷或借用共享块，到订阅回调校验完全部业务字节。计时包含数据生成、传输、排队、协程调度和校验。CSV 中 `p50_ns`、`p99_ns` 记录完成延迟，`entry_p50_ns`、`entry_p99_ns` 只计到回调入口。
- **按时交付**　以原计划的下一帧发送时刻为期限，周期约 33.33 ms。发布线程晚启动也会占用该帧的时间预算。按时交付率为 `(received - deadline_missed) / attempted`。

本次只测了同机单发单收的一种负载。[下方历史对照](#v010-历史对照)来自另一批运行，两批数据无法单独说明版本升级对延迟的影响。

### 如何复测 v0.1.1

使用 [v0.1.1 源码](https://github.com/xubenshan/cmw/tree/v0.1.1)，按[快速开始](../README.md#快速开始)完成 Release 构建后，从仓库根目录执行。脚本为 4 MiB 定频负载预设了 32 帧预热，每次使用新目录以保留先前结果。

```bash
out=$(mktemp -d)
python3 benchmark/compare_node.py --binary build/cmw_benchmark_node \
  --suite paced --sizes 4194304 --rate 30 --count 120 \
  --workers 2 --pending 32 --overflow drop_oldest --repeat 5 \
  -o "$out/v0.1.1.csv" &&
printf '逐轮记录和汇总表保存在 %s\n' "$out"
```

检查 `v0.1.1.csv` 的 15 行记录是否均为 `run_status=ok`、`delivery_status=complete`。在 `v0.1.1-summary.csv` 中查看 `on_time_pct`，将 `median_p50_ns` 和 `median_p99_ns` 除以 1,000,000 即得表中毫秒值。

## v0.1.0 历史对照

> 以下保留 v0.1.0 的 AArch64 测试和性能数据。提交 `2b3e0f0` 在 [x86-64 的 GitHub Actions 测试](https://github.com/xubenshan/cmw/actions/runs/50646775020)中有 13 项因协程栈未对齐而崩溃。v0.1.1 已[统一两种架构的栈对齐方式](../croutine/croutine_context.h)，[x86-64 回归测试](https://github.com/xubenshan/cmw/actions/runs/50651915403)全部 68 项通过。

本轮处理了三个并发问题和三个功能问题。对照程序分别来自修复前的 `73e0dc5` 和完成六项修复的 `fdfcd83`。两版均使用 2 个 Classic 工作线程、深度为 32 的订阅队列和相同的传输配置，通过完整 Node 链路测量修复对交付和延迟的影响。

### 六项修复如何验证

| 问题 | 原因与修改 | 新增回归 |
| --- | --- | --- |
| 双线程下协程恢复可能崩溃 | 组内工作线程原来共用就绪队列，同一协程挂起前后可能运行在不同线程上。每个线程现在有自己的就绪队列和定时器，唤醒、重排和移除都找到所属线程 | [classic_resume](../tests/classic_resume_test.cpp) 用内核线程 ID 和 `std::promise` 验证单、双线程下的外部通知、主动让出和定时唤醒，还验证新任务能绕开忙线程 |
| 上下文池并发借还存在数据竞争 | 链表头带版本号可阻止过期更新提交，但弹出线程仍可能和归还线程同时读写节点的 `next`。改为原子链接，分开存放链表元数据和协程栈，构造失败时归还槽位 | [context_pool_concurrent](../tests/context_pool_test.cpp) 用 4 个线程竞争 2 个槽位，共成功借还 80,000 次，检查重复借出、归还遗漏、空池与对象生命周期 |
| 单帧回调在 `Yield()` 后挂起 | 取数成功后仍带着 `DATA_WAIT` 进入用户代码。单路到四路的协程现在都在执行回调前恢复 `READY`，取不到数据时才等待 | [subscriber_yield](../tests/subscriber_yield_test.cpp) 只发一帧，回调连续让出两次后仍能读回原值。[三种通信模式的队列测试](../tests/node_queue_test.cpp)也在回调恢复后才发送下一帧 |
| `Blocker` 回调内退订死锁 | 调用用户代码时持有订阅表锁，退订会再次请求同一把锁。现在先取得回调句柄快照，释放订阅表锁再调用。并发发布仍串行执行回调 | [blocker_reentrant](../tests/blocker_test.cpp) 覆盖自退订、同名重订、嵌套发布、其他线程退订、可变回调状态及清理时重入 |
| 四路数据融合编译失败 | 四路 `DataVisitor::TryFetch` 只接收了三路参数。补齐第四路并传给 `Fusion` | [data_fusion](../tests/data_fusion_test.cpp) 混用四种类型，检查缺一路时不出结果、主路触发时取其余最新值、入队后不被覆盖，以及回调让出后继续执行 |
| RTPS 业务序号和通道号丢失 | 读端误用 DDS 历史序号，未填充通道号。现在从样本身份读取业务序号与两组身份标识，按接收端注册信息填充通道号，保留原有报文格式 | [rtps_metadata](../tests/rtps_metadata_test.cpp) 让同一写端向本进程和另一进程发送，核对 `4294968530`、零、最高位、最大值及自定义通道号 |

#### 使用边界

- **工作线程与 CPU 核心是两个概念。** Classic 从接管协程起保证工作线程不变。新任务在组内轮转分配，优先选择空闲线程。优先级和同级 FIFO 在每个工作线程内生效。正在执行的同步阻塞操作会推迟同线程的其他任务，关键控制回调可单独分组。操作系统仍可以把工作线程调度到其他 CPU 核心。
- 直接手动 `Resume()` 后再交给 Classic 的协程，首次移交仍可能换线程。应用须确保移交时没有依赖原线程的资源。常规 Node 订阅由 Classic 从头调度。
- `Blocker::Unsubscribe()` 对下一次取得的回调快照生效。已进入当前快照的回调仍可能执行完毕。回调需要跨越退订过程访问的对象应由调用方保证生命周期。
- RTPS 沿用原来的元数据布局。通道 ID 取接收端的注册值，发送端临时写入的其他通道 ID 不会覆盖它。本次验证包含本机跨进程收发，没有覆盖两台物理主机间的网络。

### 回归环境与方法

Release 构建的 [68 项 CTest 用例](results/stability/ctest.csv) 全部通过，耗时 15.77 秒。六项新测试又各自连续运行 10 次，额外 60 次全部通过。针对截图中的双线程复现程序还单独运行了 20 次，挂起前后的内核线程 ID 每次都相同。修复回调状态之前，单帧测试收到消息后停在第一次 `Yield()`，修复后可连续让出两次并完成回调。

Ubuntu 24.04、AArch64、6 个逻辑 CPU、GCC 13.3、CMake 3.28.3、Fast DDS 2.14.6、Fast CDR 2.2.8。最终构建使用 C++14、Release、`-O3 -DNDEBUG`，开启项目默认测试和基准程序，未开启可选 ROS 2 对照。以下命令从仓库根目录运行。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DFASTDDS_PREFIX=/opt/ros/jazzy \
  -DBUILD_TESTING=ON -DCMW_BUILD_BENCHMARKS=ON
cmake --build build -j3
ctest --test-dir build --output-on-failure
ctest --test-dir build --output-on-failure --repeat until-fail:10 \
  -R '^(context_pool_concurrent|classic_resume|subscriber_yield|blocker_reentrant|data_fusion|rtps_metadata)$'
```

对象池的专项检查独立编译，只检查并发借还，不切换协程栈。新增的 80,000 次借还用例和原复现用例（4 个线程各尝试借用 100,000 次）均在 ThreadSanitizer 下完成，未报告数据竞争。部分运行在测试开始前因 `unexpected memory mapping` 退出，只对这个运行时初始化错误重新启动。检查范围限于对象池。

```bash
c++ -std=c++14 -O1 -g -fno-pie -no-pie -fsanitize=thread -pthread \
  -I"$PWD/.." -I"$PWD" -I"$PWD/thirdparty" tests/context_pool_test.cpp \
  -latomic -o build/context_pool_tsan
TSAN_OPTIONS=halt_on_error=1 ./build/context_pool_tsan
```

### 完整 Node 跨进程对照

[修复前逐轮数据](results/stability/before.csv) · [修复前汇总](results/stability/before-summary.csv) · [修复后逐轮数据](results/stability/after.csv) · [修复后汇总](results/stability/after-summary.csv)

每轮启动独立收发进程，通信地址设为 `127.0.0.1`。每个进程使用 2 个 Classic 工作线程，订阅队列深度为 32，溢出策略为 `DROP_OLDEST`，RTPS 写端历史深度为 2。先测修复前版本，再测修复后版本。每版各 30 轮，同一负载下轮换三种通信方式的运行顺序。

| 负载 | 发送频率 | 每轮预热 | 每轮计入统计 | 每种模式轮数 |
| --- | ---: | ---: | ---: | ---: |
| 1 KiB | 1,000 Hz | 512 帧 | 1,500 帧 | 5 |
| 4 MiB | 30 Hz | 32 帧 | 120 帧 | 5 |

完成延迟从实际开始填充消息或借用共享块计到订阅回调校验完全部业务字节。下表按轮计算 P50、P99，再分别取五轮中位数。交付率用总接收数除以总尝试数。按时率要求回调在该帧原定发送时刻后一个周期内完成，包含发送线程启动过晚造成的影响。预热和发现探测不计入统计。

**表中箭头均从修复前指向修复后，延迟单位为毫秒。**

| 载荷 | 模式 | 完成 P50 | 完成 P99 | 按时交付率 | 五轮 P99 的最小值至最大值 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 KiB | RTPS | 0.383 → 0.392 | 1.306 → 1.518 | 92.13% → 90.83% | 1.043–1.636 → 0.905–2.255 |
| 1 KiB | 普通 SHM | 0.186 → 0.185 | 0.664 → 0.755 | 99.39% → 99.01% | 0.532–0.757 → 0.361–0.842 |
| 1 KiB | 零拷贝 SHM | 0.188 → 0.182 | 0.718 → 0.656 | 99.04% → 98.09% | 0.366–4.579 → 0.346–8.537 |
| 4 MiB | RTPS | 3.231 → 3.315 | 17.821 → 16.439 | 100.00% → 99.83% | 15.585–19.033 → 13.422–20.922 |
| 4 MiB | 普通 SHM | 1.667 → 1.723 | 2.160 → 2.198 | 100.00% → 100.00% | 2.074–2.866 → 2.061–2.441 |
| 4 MiB | 零拷贝 SHM | 0.658 → 0.641 | 1.070 → 1.086 | 100.00% → 100.00% | 0.980–6.885 → 0.932–5.136 |

#### 如何解读结果

- **交付完整性。** 两版各尝试发送 24,300 帧，各收到 24,300 帧。60 轮均完成，没有发送失败、队列丢弃、重复、乱序或内容校验错误。两版在该负载下均能完整交付。单发单收基准无法触发全部六种问题，修复效果需要结合前面的专项测试判断。
- **1 KiB、1,000 Hz。** 修复后 RTPS、普通 SHM、零拷贝 SHM 的实际尝试频率中位数分别为 999.69、999.95、999.92 Hz。三者各收到 7,500 帧，其中分别有 688、74、143 帧超过计划期限。RTPS 和普通 SHM 的 P99 中位数分别升高 16.2% 和 13.8%。零拷贝 SHM 的 P99 中位数下降 8.6%，但第一轮 P99 达 8.537 ms，贡献了 143 帧迟到中的 108 帧，按时率仍有下降。若控制周期限制为 1 ms，三种模式都未做到每帧按时。
- **4 MiB、30 Hz。** 修复后各模式均收到 600 帧。两种 SHM 全部按时，RTPS 有 1 帧超期。零拷贝 SHM 的完成 P50 为 0.641 ms，低于普通 SHM 的 1.723 ms 和 RTPS 的 3.315 ms。零拷贝 SHM 的最慢一轮 P99 为 5.136 ms，高于普通 SHM 的 2.441 ms。对偶发停顿敏感的应用还要关注各轮范围。
- **判断范围。** 六组 P50 的相对变化都在 3.5% 以内。P99 在两版之间有升有降，各组五轮的取值范围均有重叠。测量使用同一台虚拟机，先后运行两个版本，且一次包含六处修改。现有样本无法把尾延迟的变化单独归因于协程固定线程，也无法证明硬实时能力。

### 如何复测两版

从含有两个提交的仓库根目录运行。以下命令将两份源码分别导出到临时目录，独立构建静态库和基准程序，避免切换当前工作区。两版共用同一份[测量脚本](../benchmark/compare_node.py)和同一份基础配置，运行时请避免并行编译和其他高负载任务。

```bash
set -e
work=$(mktemp -d)
for rev in 73e0dc5 fdfcd83; do
  mkdir -p "$work/$rev/cmw"
  git archive "$rev" | tar -x -C "$work/$rev/cmw"
  cmake -S "$work/$rev/cmw" -B "$work/$rev/out" \
    -DCMAKE_BUILD_TYPE=Release -DFASTDDS_PREFIX=/opt/ros/jazzy \
    -DBUILD_TESTING=OFF -DCMW_BUILD_BENCHMARKS=ON
  cmake --build "$work/$rev/out" --target cmw_benchmark_node -j3
done
for rev in 73e0dc5 fdfcd83; do
  env -u LD_PRELOAD LD_LIBRARY_PATH=/opt/ros/jazzy/lib \
    python3 benchmark/compare_node.py --binary "$work/$rev/out/cmw_benchmark_node" \
      --suite paced --sizes 1024 4194304 --workers 2 --pending 32 \
      --overflow drop_oldest --repeat 5 -o "$work/$rev.csv"
done
printf '结果目录 %s\n' "$work"
```
