# CMW 通信基准与自动化回归

从项目根目录运行。默认构建使用 C++14，批量脚本只依赖 Python 3 标准库。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
ctest --test-dir build --output-on-failure
export CMW_PATH=$PWD
```

下文的 `cmw_benchmark_transport` 直接调用 Transport。要把 Node 订阅队列、协程唤醒和业务回调计入耗时，请使用 [Node 端到端基准](node_benchmark.md)。两套程序共用载荷生成与校验逻辑，Node 基准为三种模式都启用全量校验。

## 先检查消息交付

```bash
./build/cmw_benchmark_transport shm --count 100 --rate 100 --strict
./build/cmw_benchmark_transport rtps --count 100 --rate 100 --strict
./build/cmw_benchmark_transport rtps --mode local --size 65536 --consumers 2
```

默认 `--mode process` 在初始化 CMW 前 fork。子进程发布，父进程订阅并打印统计。两者通过 Unix 套接字交换配置、就绪信号、进度和资源计数。探测帧和计量帧都经过 CMW。使用 `--mode local` 时，发布线程和接收端位于同一进程。

发布者重复发送与测量载荷等大的 0 号探测帧，所有消费者收到后才开始计时。正式序号从 1 到 N，基准程序不会重发正式序号。发布端发送结束后保持存活，让接收端等待在途消息。收齐时再留出 5 ms 的静默窗口观察排队的重复消息，延长最多 20 ms，且不超过配置的等待时长。单次实验中的数据仅代表这一观测窗口。

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--size` | 1024 | 业务载荷字节数，允许 1 到 4194304。序号、时间戳和序列化开销另计 |
| `--count` | 1000 | 发布消息数，与消费者数量之积最多 1600 万，限制精确统计的内存开销 |
| `--rate` | 0 | 目标频率，单位 Hz。0 表示连续发送，正值使用单调时钟按绝对时间调度 |
| `--consumers` | 1 | 同一接收进程内创建 1 到 8 个订阅者。CMW 按话题复用底层 Reader，各回调共享分发资源 |
| `--slow-us` | 0 | 给第一个消费者的每次正式回调增加处理时间，单位微秒。同话题的其他消费者仍会因串行执行而排队 |
| `--drain-ms` | 1000 | 发送完成后允许在途消息继续到达的时间。超过窗口的消息记为未交付 |
| `--depth` | 2 | 仅限 DDS，可靠、易失、KEEP_LAST 的历史深度，可选 1 到 64 |
| `--fill` | 零拷贝开启，普通 SHM 关闭 | 两条 SHM 路径可用。逐帧生成随序号变化的字节图案，接收端逐字节校验 |
| `--strict` | 关闭 | 出现丢失、重复或乱序时也返回非零状态。CTest 正常投递用例采用该模式 |

默认模式允许带有丢失或重复的负载测试正常输出统计。无法创建端点、连接失败、消息无效、没有任何有效交付等会返回非零状态。整条命令需要硬性时间上限时可用 Linux 的 `timeout`，批量脚本已对每个实验的进程组设置超时。

## 指标解释

末尾以 `transport_shm`、`transport_shm_zero_copy`、`transport_rtps` 或 `transport_ros2` 开头的一行给出测量结果。CSV 中的 `run_status` 反映实验进程是否正常执行，`delivery_status` 反映消息交付质量。检查两列可区分程序故障和过载缺帧。

| 字段 | 计算方法 |
|---|---|
| `expected` | 发送数量乘消费者数量 |
| `received`、`messages` | 按消费者和序号去重后的有效投递数，两个字段值相同 |
| `lost`、`loss_pct` | 应投递数减去有效投递数，百分比以应投递数为分母 |
| `duplicates`、`duplicate_pct` | 同一消费者再次收到同一序号的次数，百分比以全部合法到达次数为分母 |
| `out_of_order`、`out_of_order_pct` | 首次到达但序号小于该消费者此前最高序号的次数，百分比以有效投递数为分母 |
| `invalid` | 超范围序号、错误长度或载荷标记异常。普通模式检查首尾，`validation=full` 时逐字节检查整个业务载荷 |
| `throughput_msg_per_s` | 有效投递数除以观测秒数。多消费者时是汇总投递速率。计时截止于发送结束与最后一次有效投递中较晚者，排除等待丢失消息的空闲尾段 |
| `p50_ns`、`p95_ns`、`p99_ns`、`p999_ns`、`max_ns` | 从发布调用前到接收回调完成指定处理延迟的纳秒数。每次有效投递仅计一次，分位数取升序第 ceil(p × N) 项，P99.9 对小样本常等于最大值 |
| `tx_*`、`rx_*` | 基于 Linux getrusage 的进程 CPU 微秒、CPU 百分比、峰值 RSS（KiB）、主动和被动上下文切换次数。峰值 RSS 是进程生命周期高水位 |
| `cpu_us_per_delivery` | 两侧 CPU 时间之和除以有效投递数。同进程模式仅统计一次进程 CPU |
| `tx_window_ns`、`rx_window_ns` | 两侧资源观测时长。接收端包含等待缺失消息的时间。CPU 百分比按各自窗口计算，多线程可能超过 100% |

同进程模式下 `resource_scope=combined`，进程资源统一记在 `rx_*`，`tx_*` 的资源计数置零。基准使用精确序号位图和延迟样本，会额外占用内存。长时间或大规模实验应预留统计内存和共享内存空间。

## 批量运行、反复启动与慢消费者

```bash
python3 benchmark/run_transport_matrix.py --output build/smoke.csv
python3 benchmark/run_transport_matrix.py --full --count 20 --output build/matrix.csv
python3 benchmark/run_transport_matrix.py --repeat 3 --output build/restarts.csv
./build/cmw_benchmark_transport shm --count 2000 --rate 0 --slow-us 1000 --drain-ms 3000
./build/cmw_benchmark_transport rtps --size 1048576 --count 100 --rate 100 --depth 32
./build/cmw_benchmark_transport rtps --size 1024 --count 60000 --rate 1000
```

脚本逐例启动独立程序，并立即追加一行 CSV。每次指定新文件名。快速模式每种通信路径跑 5 组，每组默认 20 条。完整模式默认每组 100 条，CMW 共 240 组。

| 维度 | 取值 |
|---|---|
| 通信路径 | SHM、RTPS |
| 进程模型 | 同进程、跨进程 |
| 载荷 | 64 B、1 KiB、64 KiB、1 MiB、4 MiB |
| 消费者 | 1、2、4、8 |
| 目标频率 | 100 Hz、1000 Hz、连续发送 |

`--repeat` 覆盖每轮完整退出后重新启动。进程运行中异常退出和超时由 CTest 的 `transport_*_early_exit` 与 `transport_*_timeout` 单独验证。

## 可靠 RTPS 的大消息与慢消费者

同机跨进程传输大消息时，区分三种情况有助于定位问题。

| 现象 | 发生的位置 | 验证方法 |
| --- | --- | --- |
| 携带 RTPS 分片的 UDP 数据报到达时接收缓冲区溢出 | 操作系统的套接字接收队列 | 测试前后对比 `/proc/net/snmp` 的 UDP `RcvbufErrors`。这是网络命名空间的累计计数，其他流量也会影响结果 |
| 写端等待读端补齐样本并确认 | Fast DDS 的可靠传输历史 | 固定消息大小，调整 `--depth`，同时观察发送耗时、实际吞吐和交付数。缺少空位时发送可能等待，超时则报告发送失败 |
| 读端收齐消息后业务处理仍然跳帧 | 订阅者的待处理队列与协程回调 | 在业务消息中记录帧号并测量回调耗时。直接使用 `Transport` 的基准不包含 `Node` 的待处理队列 |

### 默认深度为 2 时如何处理第 3 条消息

1. RTPS 参与者向系统申请 4 MiB 的套接字接收缓冲区，减少一批分片集中到达时的溢出。实际容量受操作系统限制。这个设置不会调整主机全局参数，也不会限制单条业务消息的长度。
2. `RELIABLE + KEEP_LAST` 的历史窗口已满时，写端取出最旧样本的序号并等待确认。Fast DDS 等待期间释放历史锁，接收确认的线程可以继续工作。1 秒内未能确认时，新写入返回失败，原样本仍可用于重传。应用层应检查返回值。
3. `VOLATILE` 写端的历史容量与深度一致，窗口满时 Fast DDS 可以随数据发送心跳。可靠的 `KEEP_LAST` 写端使用 10 ms 周期心跳，读端的心跳响应延迟设为 1 ms。这样即使发送方正在等待空位，双方也能继续交换确认信息。更及时的反馈会增加控制报文和唤醒次数。
4. `TRANSIENT_LOCAL` 需要为晚加入者保留最近的历史，先成功写入新样本再清理超出深度的旧样本。`KEEP_ALL` 没有上述深度限制，可靠写端继续沿用原有的心跳周期计算方式。`BEST_EFFORT` 没有新增确认等待。

### 怎样复测

```bash
export CMW_PATH="$PWD"
ctest --test-dir build -R 'transport_rtps_(large_burst|backpressure)' \
  --repeat until-fail:10 --output-on-failure
./build/cmw_benchmark_transport rtps --mode process --size 4194304 \
  --count 1000 --rate 100 --depth 2 --strict
./build/cmw_benchmark_transport rtps --mode process --size 4194304 \
  --count 25 --rate 100 --consumers 2 --slow-us 20000 --depth 2 --strict
```

`transport_rtps_large_burst` 在探测完成后连续发送 20 条交替为 1 MiB 和 4 MiB 的消息。发送端发完整个批次后才读取应用层回执，接收端按序号逐字节比对载荷。`transport_rtps_backpressure` 使用深度 1，故意暂停第一个接收回调，验证写入超时、解除阻塞后的顺序和恢复能力。

最后一条命令让首个消费者每次处理额外耗时 20 ms，而目标发布间隔为 10 ms。两名消费者共应收到 50 次有效投递。即使全部交付，实际发送频率也可能低于目标值。评估时请同时查看 `received`、`lost`、`tx_window_ns` 和 `throughput_msg_per_s`。

## 普通 SHM 与零拷贝对比

普通 `shm` 默认复用固定字符串并检查首尾字节。比较时给它加上 `--fill`，使两边执行相同的业务工作。零拷贝模式 `shm_zero_copy` 自动启用这项设置。

```bash
export CMW_PATH="$PWD"
for path in shm shm_zero_copy; do
  ./build/cmw_benchmark_transport "$path" --mode process --fill --strict \
    --size 4194304 --count 240 --consumers 1 --rate 0
done

# 快速检查两条 SHM 路径，或加 --full 执行完整矩阵。
python3 benchmark/run_transport_matrix.py --shm-compare --strict -o build/shm-smoke.csv

# 10 种工作负载，每种路径各运行 5 次。输出原始 CSV 和同名 -summary.csv。
python3 benchmark/compare_shm.py --repeat 5 -o build/shm-pairs.csv
```

[对比脚本](../benchmark/compare_shm.py)在相邻两轮中颠倒先后顺序。每组启动独立进程进行预热和测量。单消费者跨进程连续发送覆盖 64 B、1 KiB、64 KiB、1 MiB 和 4 MiB。另测 4 MiB 双消费者、1 和 4 MiB 的 100 Hz 发布、同进程 4 MiB 以及每次回调额外等待 100 µs 的 1 KiB 消息。

两边都在借用或填充前取时间戳，逐帧写满 `--size` 个业务字节，并在回调中核对每个字节。普通 SHM 将图案写入可复用的本地字符串，再走原序列化通道。零拷贝将图案直接写入借用区。两边都携带额外的 8 字节序号和 8 字节时间戳，普通路径另有编码开销。零拷贝只复制这些小字段及传输元数据。两边均在校验及模拟处理后记录延迟，包含背压和排队。

汇总表每项分别取各轮中位数。`speedup` 是零拷贝与普通路径的有效投递速率之比，`cpu_saved_pct` 比较每次有效投递的收发端 CPU 时间，负值表示零拷贝开销更大。多消费者统计的是汇总投递次数。固定频率时优先比较尾延迟和 CPU 开销。不限速时同时观察吞吐和排队。不同平台的内存带宽、调度、消息尺寸和处理耗时会影响结果。

[跨进程测试](../tests/shm_zero_copy_process_test.cpp)通过 Linux `/proc/self/maps` 比对两端载荷所在 System V 内存段的 ID 和相对偏移，并逐帧检查完整图像。该检查独立于基准程序，不计入性能数据。

## SHM 混合负载与回调隔离

[混合负载基准](../benchmark/shm_mixed_benchmark.cpp)直接调用 `Transport`。同一进程中，两个独立的发布线程按各自的绝对时间表发送消息。图像先启动，首次控制消息计划在 3 ms 后发送。接收端使用两个通道，业务代码没有额外的任务队列。

| 数据流 | 模式 | 消息大小 | 目标频率 | 回调行为 |
| --- | --- | --- | --- | --- |
| 控制 | 普通 SHM | 64 B | 100 Hz | 记录到达时刻，校验序号、时间戳和载荷 |
| 图像 | 零拷贝 SHM | 1 MiB | 30 Hz | 记录到达时刻，持有只读借用并等待 0、25 或 40 ms，再逐字节校验 |

大小包含 8 字节序号和 8 字节单调时钟时间戳，普通 SHM 的序列化开销另计。延迟从填充数据后、调用 `Transmit()` 或 `Publish()` 前算到回调入口。图像等待时间模拟回调占用线程，未模拟算力饱和的推理过程。`control_over_10ms` 统计通信延迟严格超过一个控制周期的有效消息数。发布线程自身晚于计划的最大时间单独记录在 `*_max_release_lag_ns`。这里没有测量整车闭环控制周期。

### 单次运行与版本对比

先按 README 编译当前版本。如只需测试当前实现，可以运行前两条命令。对比旧版时，从 `ec48519` 导出原始代码，只加入同一份基准源码和构建目标。解压目录名应为 `cmw`，以便解析项目头文件。

```bash
export CMW_PATH="$PWD"
./build/cmw_benchmark_shm_mixed --seconds 2 --delay-ms 25

base=$(mktemp -d)
mkdir "$base/cmw"
git archive ec48519 | tar -x -C "$base/cmw"
cp benchmark/shm_mixed_benchmark.cpp "$base/cmw/benchmark/"
cat >> "$base/cmw/CMakeLists.txt" <<'CMAKE'

add_executable(cmw_benchmark_shm_mixed benchmark/shm_mixed_benchmark.cpp)
target_link_libraries(cmw_benchmark_shm_mixed PRIVATE cmw)
CMAKE
cmake -S "$base/cmw" -B "$base/build" -DCMAKE_BUILD_TYPE=Release \
  -DFASTDDS_PREFIX=/opt/ros/jazzy -DBUILD_TESTING=OFF
cmake --build "$base/build" -j4 --target cmw_benchmark_shm_mixed

python3 benchmark/compare_shm_mixed.py \
  --baseline "$base/build/cmw_benchmark_shm_mixed" \
  --binary build/cmw_benchmark_shm_mixed --repeat 5 --seconds 2 \
  -o build/shm-mixed.csv
```

[对比脚本](../benchmark/compare_shm_mixed.py)逐轮交替新旧版的先后顺序，每次启动独立进程。默认测 0、25、40 ms 三档。只测 25 ms 长负载时，可改用 `--delay-ms 25 --seconds 30 --repeat 1`。每次运行请使用新的输出路径。原始 CSV 保留各轮的消息计数、延迟、发布窗口、CPU、内存峰值和上下文切换。某轮发送失败、漏收、重复、乱序或内容校验失败时，脚本保留该轮记录并以非零状态退出。

### AArch64 本机实测

Ubuntu 24.04，Release 构建，C++14，每轮发送 2 秒，每个版本每档各 5 轮。下表分别取各轮 P50、P99 和进程 CPU 占用的中位数，超出 10 ms 的条数合并统计。每格左侧为 `ec48519`，右侧为隔离后的实现。每版本每档均按序收到 1,000 条控制消息和 300 帧图像，逐帧校验通过。

| 图像回调额外等待 | 控制 P50（ms） | 控制 P99（ms） | 控制延迟超过 10 ms（条） | 进程 CPU 占用 |
| --- | --- | --- | --- | --- |
| 0 ms | 0.083 → 0.167 | 0.257 → 0.873 | 0 → 6 | 11.02% → 12.40% |
| 25 ms | 10.407 → 0.162 | 51.051 → 0.455 | 538 → 18 | 5.80% → 12.49% |
| 40 ms | 1286.634 → 0.164 | 2041.333 → 0.488 | 1000 → 0 | 5.73% → 10.80% |

**30 秒连续发布。** 另用 25 ms 图像负载对每个版本各测一轮，双方都完整收到 3,000 条控制消息和 900 帧图像。控制 P99 从 28.752 ms 降至 0.656 ms，超过 10 ms 的消息从 1,439 条降至 6 条（47.97% → 0.20%）。最大延迟从 69.118 ms 增至 97.531 ms，进程 CPU 占用从 3.15% 增至 10.14%。测试机上的偶发长延迟仍然存在。

- 25 ms 低于约 33.3 ms 的图像周期，旧版控制消息仍会在图像回调后排队。40 ms 超过图像周期，旧版每轮每通道只取一帧，控制通道的读取速率也随图像降到约每秒 25 条。新版图像自身仍会排队，40 ms 档图像到达延迟 P99 中位数约为 481 ms。短测发送结束后会等待积压排空，持续过载仍会触发图像通道背压。
- **保留异常轮次。** 25 ms 档新版 5 轮的控制 P99 分别为 0.559、0.426、0.455、0.404 和 151.989 ms。18 条超过 10 ms 的消息全部出现在第 5 轮，最大延迟为 152.029 ms。同轮控制和图像发布线程也分别出现了最大约 130 ms、241 ms 的调度落后。数据表明发布侧也有抖动，无法仅凭这次测量确定根因。表中 P99 是各轮分位数的中位数，不能代表合并样本的 P99 或最坏延迟上界。
- **资源代价。** 轻载时多一次线程唤醒，控制延迟有所上升。CPU 按进程用户态和内核态时间之和除以包含排空的测量时长计算，100% 相当于占满一个逻辑核心。旧版图像回调休眠时轮询也停止，新版继续检查其他通道。
- [隔离回归测试](../tests/shm_dispatch_isolation_test.cpp)使用显式信号阻塞回调并压满共享环。测试要求其他通道在放行前完成交付，放行后原通道按序恢复。CTest 单独校验这些行为，避免在不同机器上使用固定的 P99 门槛。

## 共享内存高负载测试

旧版把通道和数据块下标放进全局通知环。写端释放写锁后，读端还没有拿到读锁，这段时间内块可以再次被选中。以 512 个小消息块为例，如果读端尚未处理第 1 条，写端就开始写第 513 条，两条通知可能先后读到同一份新内容。因此，仅统计回调次数会漏掉错误。应同时检查唯一序号数、重复数和顺序。

新版让每个接收进程在通道内保留自己的读取位置。若最慢读端还有一整圈未读，发送端会等待读取进度。更大的消息需要切换内存段时，必须先排空全部旧消息。等待超时会拒绝本次写入，因此还要检查发送结果和实际发布耗时。

```bash
export CMW_PATH="$PWD"
ctest --test-dir build -R '^shm_(queue|slow_reader|reader_exit|concurrent)$' \
  --repeat until-fail:10 --output-on-failure

# 不限制发送速率，第一名消费者在回调内额外等待指定时间。
for mode in process local; do
  ./build/cmw_benchmark_transport shm --mode "$mode" --size 1024 \
    --count 2000 --rate 0 --slow-us 1000 --drain-ms 3000 --strict
  ./build/cmw_benchmark_transport shm --mode "$mode" --size 65536 \
    --count 1000 --consumers 2 --rate 0 --slow-us 1000 --drain-ms 3000 --strict
  ./build/cmw_benchmark_transport shm --mode "$mode" --size 4194304 \
    --count 120 --rate 0 --slow-us 5000 --drain-ms 3000 --strict
done
```

`--consumers 2` 表示同一接收进程中的两个回调，每个回调分别统计序号。要检查两个独立接收进程，请运行 `shm_slow_reader`。它在两个读端收到探测消息后连续发送 1,536 条，慢读端先停顿 50 ms，后续每条额外等待 100 µs。测试逐条验证业务序号、传输序号和二进制载荷。`shm_reader_exit` 让慢读端在第一条正式消息的回调内直接退出，剩余读端仍须收到全部消息。

吞吐和尾延迟会受排队、跨进程写锁和本地复制影响。比较不同版本时应使用相同的消息尺寸、回调耗时和等待窗口。严格模式下检查程序退出码以及 `received == expected`、`lost == duplicates == out_of_order == invalid == 0`。当测试预计会触发 1 秒写入超时时，请用 `shm_queue` 验证失败后原消息仍可读取，避免将写端拒绝的消息计为已发布。

## 两台机器上的 RTPS

两端须能建立控制连接并完成 Fast DDS 发现，`CMW_IP` 分别设为本机可达网卡地址。控制连接为单次、无认证的 TCP 连接，只在可信测试网段使用。示例地址需要替换为两端实际地址，先在接收机运行第一条，再在发布机运行第二条。

```bash
CMW_IP=192.0.2.10 ./build/cmw_benchmark_transport rtps --listen 192.0.2.10:19450 --count 500 --rate 100
CMW_IP=192.0.2.11 ./build/cmw_benchmark_transport rtps --connect 192.0.2.10:19450 --count 500 --rate 100
```

两端核对配置后开始测量。跨机默认输出延迟为 `NA`，吞吐率使用接收端发出开始信号后的本地时间窗口与发送时长中较长者，可能包括控制信号传播时间。仅在已独立验证两机系统时钟同步精度时，才给两端同时加 `--synced-clocks`。这会使用系统时间计算单向延迟，检测到负延迟会使该次延迟统计失效。程序无法检测所有时钟误差。CTest 的 `benchmark_split_roles` 仅覆盖回环地址上的独立进程、时钟选项及配置冲突。

## 可选的 ROS 2 Fast DDS 对照

已安装 ROS 2 Jazzy、rclcpp、std_msgs 和 rmw_fastrtps_cpp 时，可单独构建 C++17 对照目标。普通 CMW 构建不需要启用此选项。

```bash
source /opt/ros/jazzy/setup.bash
cmake -S . -B build_ros2 -DCMAKE_BUILD_TYPE=Release -DCMW_BUILD_ROS2_BENCHMARK=ON
cmake --build build_ros2 -j2 --target cmw_benchmark_ros2
ctest --test-dir build_ros2 -R '^benchmark_ros2_process$' --output-on-failure
python3 benchmark/run_transport_matrix.py --ros2-binary build_ros2/cmw_benchmark_ros2 --output build/compare.csv
```

对照程序运行时检查实际 RMW 为 `rmw_fastrtps_cpp`，用 UInt8MultiArray 携带同样的业务字节数和 16 字节序号时间戳。两边共用发布节奏、发现预热、统计与退出逻辑。ROS 2 的订阅由单线程执行器处理，禁用 rclcpp 进程内捷径。Fast DDS 仍可选择本机共享内存。两边的消息编码和调度机制有差异，结果应理解为应用端到端对照。快速对照共 15 组，完整对照共 360 组。
