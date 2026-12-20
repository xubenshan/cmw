# cmw
基于Cyberrt和fast-dds的中间件项目

## Build

The project requires a C++14 compiler, CMake 3.16 or newer, and Fast DDS.
The default Fast DDS prefix is `/opt/ros/jazzy`; override it when necessary:

```bash
cmake -S . -B build -DFASTDDS_PREFIX=/path/to/fastdds
cmake --build build -j
ctest --test-dir build --output-on-failure
```

## Benchmark

Build the local serialization benchmark with the default configuration and run:

```bash
./build/cmw_benchmark_serialize
```

The benchmark reports P50, P99, and maximum serialization round-trip latency.

The transport benchmark uses separate publisher and subscriber processes by
default. Use `--mode local` for a same-process run. See the
[benchmark guide](doc/transport_benchmark.md) for metric definitions,
slow consumers, two-host RTPS, and the optional ROS 2 Fast DDS comparison.

```bash
export CMW_PATH=$PWD
./build/cmw_benchmark_transport shm
./build/cmw_benchmark_transport rtps
./build/cmw_benchmark_transport rtps --size 1024 --count 1000 --rate 100 --strict
python3 benchmark/run_transport_matrix.py --output build/transport.csv
```

The matrix writes a new CSV file and preserves existing results. Inspect
`delivery_status`, `received`, `lost`, `duplicates`, and `out_of_order` for
each completed run. The default load test reports partial delivery. Use
`--strict` on a single run to fail on any delivery anomaly.

The standalone robot pipeline demonstrates a sensor-to-control chain using
`/sim/scan`, `/sim/obstacle`, `/sim/plan`, and `/sim/cmd_vel` topics:

```bash
CMW_PATH=$PWD ./build/cmw_robot_pipeline
```

The pipeline prints the number of processed messages and the latest end-to-end
latency. It uses unique topic names per process so repeated runs do not reuse
transient DDS history.

## Architecture

```text
Node / Publisher / Subscriber API
                |
       discovery + scheduler
                |
       Transport / Dispatcher
          /              \
   Shared memory        RTPS/DDS
```

## RTPS behavior and regression tests

The data and discovery writers request buffers using the serialized length.
`QosProfile::msg_size` is an initial allocation hint. Larger messages can grow
the cache. Discovery packets append `channel_id` to the old field list. For
legacy discovery packets the receiver derives the ID from the channel name.

The RTPS endpoint and its discovery record use the same reliability and
durability policies. A process shares one reader per channel. Requesting
incompatible reliability or durability for that reader fails. A
`TRANSIENT_LOCAL` writer retains the last `depth` samples with `KEEP_LAST`
and all samples with `KEEP_ALL` for its lifetime. Use a bounded history for
high-rate topics. A `VOLATILE` writer does not replay old samples.

CTest checks cross-process SHM and RTPS delivery, including 254-, 255-, and
256-byte serialized samples, embedded zeros, and a 1 MiB payload in reliable
mode. It also checks discovery JOIN/LEAVE across processes, both discovery
formats, QoS mapping, late joins, delivery to two local subscribers, timeout
and early-exit cleanup, SHM boundaries, the robot pipeline and benchmark
accounting. All checks also run with `NDEBUG` enabled. Python 3 enables the
loopback test for the two standalone benchmark roles. Turning
`CMW_BUILD_BENCHMARKS` off leaves the core regression tests available.
The transport tests run serially with a timeout. To repeat the RTPS and discovery
tests, run

```bash
ctest --test-dir build -R 'rtps|topology' --repeat until-fail:10 --output-on-failure
```
