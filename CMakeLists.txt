cmake_minimum_required(VERSION 3.16)

project(cmw VERSION 0.1.1 LANGUAGES CXX ASM)

option(CMW_BUILD_EXAMPLES "Build the legacy example programs" OFF)
option(CMW_BUILD_BENCHMARKS "Build local performance benchmarks" ON)
option(CMW_BUILD_ROS2_BENCHMARK "Build an optional ROS 2 Fast DDS comparison" OFF)

set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(FASTDDS_PREFIX "/opt/ros/jazzy" CACHE PATH "Fast DDS installation prefix")

find_package(Threads REQUIRED)
find_path(FASTDDS_INCLUDE_DIR
    NAMES fastrtps/rtps/RTPSDomain.h
    PATHS "${FASTDDS_PREFIX}/include/fastrtps" "${FASTDDS_PREFIX}/include"
    REQUIRED)
find_path(FASTCDR_INCLUDE_DIR
    NAMES fastcdr/Cdr.h
    PATHS "${FASTDDS_PREFIX}/include/fastcdr" "${FASTDDS_PREFIX}/include"
    REQUIRED)
find_path(FOONATHAN_MEMORY_INCLUDE_DIR
    NAMES foonathan/memory/memory_pool.hpp
    PATHS "${FASTDDS_PREFIX}/include/foonathan_memory" "${FASTDDS_PREFIX}/include"
    REQUIRED)
find_library(FASTDDS_LIBRARY
    NAMES fastrtps fastdds
    PATHS "${FASTDDS_PREFIX}/lib"
    REQUIRED)
find_library(FASTCDR_LIBRARY
    NAMES fastcdr
    PATHS "${FASTDDS_PREFIX}/lib"
    REQUIRED)
find_library(FOONATHAN_MEMORY_LIBRARY
    NAMES foonathan_memory-0.7.3 foonathan_memory
    PATHS "${FASTDDS_PREFIX}/lib"
    REQUIRED)
find_library(UUID_LIBRARY NAMES uuid REQUIRED)

file(GLOB_RECURSE CMW_SOURCES CONFIGURE_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/*.cpp")
list(FILTER CMW_SOURCES EXCLUDE REGEX "/example/")
list(FILTER CMW_SOURCES EXCLUDE REGEX "/benchmark/")
list(FILTER CMW_SOURCES EXCLUDE REGEX "/demo/")
list(FILTER CMW_SOURCES EXCLUDE REGEX "/tests/")
list(FILTER CMW_SOURCES EXCLUDE REGEX "/build[^/]*/")
list(FILTER CMW_SOURCES EXCLUDE REGEX "/thirdparty/test\\.cpp$")

if(CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64|ARM64")
    set(CMW_CONTEXT_ASM croutine/swap_aarch64.S)
else()
    set(CMW_CONTEXT_ASM croutine/swap_x86_64.S)
endif()

add_library(cmw STATIC ${CMW_SOURCES} ${CMW_CONTEXT_ASM})
target_include_directories(cmw
    PUBLIC
        "${CMAKE_CURRENT_SOURCE_DIR}/.."
        "${CMAKE_CURRENT_SOURCE_DIR}"
        "${CMAKE_CURRENT_SOURCE_DIR}/thirdparty"
        "${FASTDDS_INCLUDE_DIR}"
        "${FASTCDR_INCLUDE_DIR}"
        "${FOONATHAN_MEMORY_INCLUDE_DIR}")
target_compile_options(cmw PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(cmw
    PUBLIC
        ${FASTDDS_LIBRARY}
        ${FASTCDR_LIBRARY}
        ${FOONATHAN_MEMORY_LIBRARY}
        ${UUID_LIBRARY}
        Threads::Threads
        rt
        atomic
        dl)

add_executable(cmw_robot_pipeline demo/robot_pipeline.cpp)
target_link_libraries(cmw_robot_pipeline PRIVATE cmw)

include(CTest)

if(BUILD_TESTING)
    add_executable(cmw_test_logger tests/logger_test.cpp)
    target_link_libraries(cmw_test_logger PRIVATE cmw)
    add_test(NAME logger_concurrent COMMAND cmw_test_logger)
    set_tests_properties(logger_concurrent PROPERTIES TIMEOUT 15)

    add_executable(cmw_test_context_pool tests/context_pool_test.cpp)
    target_link_libraries(cmw_test_context_pool PRIVATE cmw)
    add_test(NAME context_pool_concurrent COMMAND cmw_test_context_pool)
    set_tests_properties(context_pool_concurrent PROPERTIES
        TIMEOUT 30 RUN_SERIAL TRUE)

    add_executable(cmw_test_classic_resume tests/classic_resume_test.cpp)
    target_link_libraries(cmw_test_classic_resume PRIVATE cmw)
    add_test(NAME classic_resume COMMAND cmw_test_classic_resume)
    set_tests_properties(classic_resume PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}/tests/classic" TIMEOUT 20 RUN_SERIAL TRUE)

    add_executable(cmw_test_subscriber_yield tests/subscriber_yield_test.cpp)
    target_link_libraries(cmw_test_subscriber_yield PRIVATE cmw)
    add_test(NAME subscriber_yield COMMAND cmw_test_subscriber_yield)
    set_tests_properties(subscriber_yield PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}" TIMEOUT 10 RUN_SERIAL TRUE)

    add_executable(cmw_test_blocker tests/blocker_test.cpp)
    target_link_libraries(cmw_test_blocker PRIVATE cmw)
    add_test(NAME blocker_reentrant COMMAND cmw_test_blocker)
    set_tests_properties(blocker_reentrant PROPERTIES
        TIMEOUT 10 RUN_SERIAL TRUE)

    add_executable(cmw_test_data_fusion tests/data_fusion_test.cpp)
    target_link_libraries(cmw_test_data_fusion PRIVATE cmw)
    add_test(NAME data_fusion COMMAND cmw_test_data_fusion)
    set_tests_properties(data_fusion PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}" TIMEOUT 10 RUN_SERIAL TRUE)

    add_executable(cmw_test_rtps_metadata tests/rtps_metadata_test.cpp)
    target_link_libraries(cmw_test_rtps_metadata PRIVATE cmw)
    add_test(NAME rtps_metadata COMMAND cmw_test_rtps_metadata)
    set_tests_properties(rtps_metadata PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR};CMW_IP=127.0.0.1" TIMEOUT 15 RUN_SERIAL TRUE)

    add_executable(cmw_test_serialize tests/data_stream_test.cpp)
    target_link_libraries(cmw_test_serialize PRIVATE cmw)
    add_test(NAME data_stream_regression COMMAND cmw_test_serialize)

    add_executable(cmw_test_croutine tests/croutine_test.cpp)
    target_link_libraries(cmw_test_croutine PRIVATE cmw)
    add_test(NAME croutine_regression COMMAND cmw_test_croutine)

    add_executable(cmw_test_async tests/async_queue_test.cpp)
    target_link_libraries(cmw_test_async PRIVATE cmw)
    add_test(NAME async_default COMMAND cmw_test_async)
    add_test(NAME async_small COMMAND cmw_test_async --small)
    add_test(NAME async_first_shutdown COMMAND cmw_test_async --race)
    set_tests_properties(async_default async_first_shutdown PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}" TIMEOUT 20 RUN_SERIAL TRUE)
    set_tests_properties(async_small PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}/tests/async" TIMEOUT 20 RUN_SERIAL TRUE)

    add_executable(cmw_test_scheduler_affinity tests/scheduler_affinity_test.cpp)
    target_link_libraries(cmw_test_scheduler_affinity PRIVATE cmw)
    add_test(NAME classic_affinity COMMAND cmw_test_scheduler_affinity)
    set_tests_properties(classic_affinity PROPERTIES TIMEOUT 15 RUN_SERIAL TRUE)

    add_executable(cmw_test_classic tests/classic_scheduler_test.cpp)
    target_link_libraries(cmw_test_classic PRIVATE cmw)
    add_test(NAME classic_scheduler COMMAND cmw_test_classic)
    add_test(NAME classic_idle_shutdown COMMAND cmw_test_classic --idle)
    add_test(NAME classic_groups COMMAND cmw_test_classic --groups)
    add_test(NAME classic_policy_fallback COMMAND cmw_test_classic --fallback)
    set_tests_properties(classic_groups classic_policy_fallback PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}/tests/classic" TIMEOUT 20 RUN_SERIAL TRUE)
    set_tests_properties(classic_scheduler classic_idle_shutdown PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}" TIMEOUT 20 RUN_SERIAL TRUE)

    add_executable(cmw_test_transport_process tests/transport_process_test.cpp)
    target_link_libraries(cmw_test_transport_process PRIVATE cmw)
    foreach(mode IN ITEMS shm rtps)
        add_test(NAME transport_${mode}_process
            COMMAND cmw_test_transport_process ${mode})
        add_test(NAME transport_${mode}_timeout
            COMMAND cmw_test_transport_process ${mode} timeout)
        add_test(NAME transport_${mode}_early_exit
            COMMAND cmw_test_transport_process ${mode} early-exit)
    endforeach()
    add_test(NAME transport_rtps_best_effort
        COMMAND cmw_test_transport_process rtps best-effort)
    add_test(NAME transport_rtps_large_burst
        COMMAND cmw_test_transport_process rtps large-burst)
    add_test(NAME transport_rtps_backpressure
        COMMAND cmw_test_transport_process rtps backpressure)

    add_executable(cmw_test_topology tests/topology_test.cpp)
    target_link_libraries(cmw_test_topology PRIVATE cmw)
    add_test(NAME topology_serialization COMMAND cmw_test_topology serialization)
    add_test(NAME topology_process COMMAND cmw_test_topology process)

    add_executable(cmw_test_rtps_qos tests/rtps_qos_test.cpp)
    target_link_libraries(cmw_test_rtps_qos PRIVATE cmw)
    add_test(NAME rtps_qos COMMAND cmw_test_rtps_qos)

    add_executable(cmw_test_rtps_behavior tests/rtps_behavior_test.cpp)
    target_link_libraries(cmw_test_rtps_behavior PRIVATE cmw)
    add_test(NAME rtps_late_join COMMAND cmw_test_rtps_behavior)

    add_executable(cmw_test_node tests/node_test.cpp)
    target_link_libraries(cmw_test_node PRIVATE cmw)
    add_test(NAME node_delivery COMMAND cmw_test_node)
    add_test(NAME node_shm_delivery COMMAND cmw_test_node shm)

    add_executable(cmw_test_registration tests/global_data_registration_test.cpp)
    target_link_libraries(cmw_test_registration PRIVATE cmw)
    add_test(NAME global_data_registration COMMAND cmw_test_registration)
    set_tests_properties(global_data_registration PROPERTIES TIMEOUT 15)

    add_executable(cmw_test_node_config tests/node_config_test.cpp)
    target_link_libraries(cmw_test_node_config PRIVATE cmw)
    add_test(NAME node_config COMMAND cmw_test_node_config)

    add_executable(cmw_test_node_transport tests/node_transport_test.cpp)
    target_link_libraries(cmw_test_node_transport PRIVATE cmw)
    add_test(NAME node_transport_modes COMMAND cmw_test_node_transport)
    set_tests_properties(node_transport_modes PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}/tests/node_modes"
        TIMEOUT 20 RUN_SERIAL TRUE)

    add_executable(cmw_test_node_transport_process tests/node_transport_process_test.cpp)
    target_link_libraries(cmw_test_node_transport_process PRIVATE cmw)
    add_executable(cmw_test_node_fanout tests/node_fanout_test.cpp)
    target_link_libraries(cmw_test_node_fanout PRIVATE cmw)
    add_executable(cmw_test_node_queue tests/node_queue_test.cpp)
    target_link_libraries(cmw_test_node_queue PRIVATE cmw)
    foreach(mode IN ITEMS rtps shm shm_zero_copy)
        add_test(NAME node_${mode}_process COMMAND cmw_test_node_transport_process ${mode})
        add_test(NAME node_queue_${mode} COMMAND cmw_test_node_queue ${mode})
        add_test(NAME node_fanout_${mode} COMMAND cmw_test_node_fanout ${mode})
        set_tests_properties(node_queue_${mode} node_fanout_${mode} PROPERTIES
            ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR};CMW_IP=127.0.0.1"
            TIMEOUT 30 RUN_SERIAL TRUE)
    endforeach()
    set_tests_properties(node_config node_shm_delivery node_rtps_process node_shm_process
        node_shm_zero_copy_process PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}" TIMEOUT 30 RUN_SERIAL TRUE)

    add_executable(cmw_test_transport_stats tests/transport_stats_test.cpp)
    target_link_libraries(cmw_test_transport_stats PRIVATE cmw)
    add_test(NAME transport_stats COMMAND cmw_test_transport_stats)

    add_executable(cmw_test_shm_segment tests/shm_segment_test.cpp)
    target_link_libraries(cmw_test_shm_segment PRIVATE cmw)
    add_test(NAME shm_segment COMMAND cmw_test_shm_segment)

    add_executable(cmw_test_shm_queue tests/shm_queue_test.cpp)
    target_link_libraries(cmw_test_shm_queue PRIVATE cmw)
    add_test(NAME shm_queue COMMAND cmw_test_shm_queue)
    add_executable(cmw_test_shm_delivery tests/shm_delivery_test.cpp)
    target_link_libraries(cmw_test_shm_delivery PRIVATE cmw)
    add_test(NAME shm_slow_reader COMMAND cmw_test_shm_delivery)
    add_test(NAME shm_reader_exit COMMAND cmw_test_shm_delivery reader-exit)
    add_test(NAME shm_concurrent COMMAND cmw_test_shm_delivery concurrent)
    foreach(test IN ITEMS shm_zero_copy shm_zero_copy_process)
        add_executable(cmw_test_${test} tests/${test}_test.cpp)
        target_link_libraries(cmw_test_${test} PRIVATE cmw)
        add_test(NAME ${test} COMMAND cmw_test_${test})
    endforeach()
    add_executable(cmw_test_shm_dispatch_isolation tests/shm_dispatch_isolation_test.cpp)
    target_link_libraries(cmw_test_shm_dispatch_isolation PRIVATE cmw)
    foreach(mode IN ITEMS shm loaned)
        add_test(NAME shm_dispatch_isolation_${mode}
            COMMAND cmw_test_shm_dispatch_isolation ${mode})
    endforeach()
    set_tests_properties(shm_dispatch_isolation_shm shm_dispatch_isolation_loaned
        shm_queue shm_slow_reader shm_reader_exit shm_concurrent
        shm_zero_copy shm_zero_copy_process PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}"
        TIMEOUT 20 RUN_SERIAL TRUE)

    # The simulator checks every command and stage. Its timing is diagnostic.
    add_test(NAME robot_pipeline COMMAND cmw_robot_pipeline)

    set_tests_properties(data_stream_regression croutine_regression
        transport_shm_process transport_shm_timeout transport_shm_early_exit
        transport_rtps_process transport_rtps_timeout transport_rtps_early_exit
        transport_rtps_best_effort transport_rtps_large_burst transport_rtps_backpressure
        topology_serialization topology_process
        rtps_qos rtps_late_join node_delivery robot_pipeline transport_stats shm_segment PROPERTIES
        ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}"
        TIMEOUT 15
        RUN_SERIAL TRUE)
endif()

if(CMW_BUILD_BENCHMARKS)
    add_executable(cmw_benchmark_serialize benchmark/serialize_benchmark.cpp)
    target_link_libraries(cmw_benchmark_serialize PRIVATE cmw)

    add_executable(cmw_benchmark_shm_mixed benchmark/shm_mixed_benchmark.cpp)
    target_link_libraries(cmw_benchmark_shm_mixed PRIVATE cmw)

    add_executable(cmw_benchmark_classic benchmark/classic_benchmark.cpp)
    target_link_libraries(cmw_benchmark_classic PRIVATE cmw)
    if(BUILD_TESTING)
        add_test(NAME benchmark_classic COMMAND cmw_benchmark_classic --duration-ms 150 --timer-us 500)
        set_tests_properties(benchmark_classic PROPERTIES
            ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}" TIMEOUT 10 RUN_SERIAL TRUE LABELS "benchmark")
    endif()

    add_executable(cmw_benchmark_node benchmark/node_benchmark.cpp)
    target_link_libraries(cmw_benchmark_node PRIVATE cmw)

    add_executable(cmw_benchmark_node_fanout benchmark/node_fanout_benchmark.cpp)
    target_link_libraries(cmw_benchmark_node_fanout PRIVATE cmw)

    add_executable(cmw_benchmark_transport benchmark/transport_benchmark.cpp)
    target_link_libraries(cmw_benchmark_transport PRIVATE cmw)
    if(CMW_BUILD_ROS2_BENCHMARK)
        find_package(rclcpp REQUIRED)
        find_package(std_msgs REQUIRED)
        find_package(rmw_fastrtps_cpp REQUIRED)
        add_executable(cmw_benchmark_ros2 benchmark/transport_benchmark.cpp)
        target_compile_features(cmw_benchmark_ros2 PRIVATE cxx_std_17)
        target_compile_definitions(cmw_benchmark_ros2 PRIVATE CMW_BENCHMARK_ROS2)
        target_link_libraries(cmw_benchmark_ros2 PRIVATE rclcpp::rclcpp
            std_msgs::std_msgs__rosidl_typesupport_cpp)
        if(BUILD_TESTING)
            add_test(NAME benchmark_ros2_process COMMAND cmw_benchmark_ros2 ros2
                --count 10 --rate 100 --size 1024 --strict)
            set_tests_properties(benchmark_ros2_process PROPERTIES
                ENVIRONMENT "RMW_IMPLEMENTATION=rmw_fastrtps_cpp;ROS_AUTOMATIC_DISCOVERY_RANGE=LOCALHOST"
                TIMEOUT 30 RUN_SERIAL TRUE LABELS "benchmark")
        endif()
    endif()
    if(BUILD_TESTING)
        foreach(capacity IN ITEMS 0 8)
            add_test(NAME benchmark_node_fanout_${capacity}
                COMMAND cmw_benchmark_node_fanout --fanout-wait-capacity ${capacity}
                    --size 65536 --count 20 --warmup 4 --rate 100 --delay-ms 40)
            set_tests_properties(benchmark_node_fanout_${capacity} PROPERTIES
                ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR};CMW_IP=127.0.0.1"
                TIMEOUT 30 RUN_SERIAL TRUE LABELS "benchmark")
        endforeach()
        add_test(NAME benchmark_shm_mixed COMMAND cmw_benchmark_shm_mixed
            --seconds 1 --delay-ms 25)
        set_tests_properties(benchmark_shm_mixed PROPERTIES
            ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}"
            TIMEOUT 15 RUN_SERIAL TRUE LABELS "benchmark")
        foreach(mode IN ITEMS shm shm_zero_copy rtps)
            add_test(NAME benchmark_node_${mode}
                COMMAND cmw_benchmark_node ${mode} --size 65536 --count 20
                    --warmup 4 --rate 100 --pending 8 --strict)
            set_tests_properties(benchmark_node_${mode} PROPERTIES
                ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR};CMW_IP=127.0.0.1"
                TIMEOUT 35 RUN_SERIAL TRUE LABELS "benchmark")
            add_test(NAME benchmark_${mode}_process
                COMMAND cmw_benchmark_transport ${mode} --mode process
                    --size 64 --count 10 --consumers 2 --rate 100 --strict)
            add_test(NAME benchmark_${mode}_local
                COMMAND cmw_benchmark_transport ${mode} --mode local
                    --size 65536 --count 5 --rate 100 --strict)
            set_tests_properties(benchmark_${mode}_process benchmark_${mode}_local
                PROPERTIES ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR}"
                           TIMEOUT 25 RUN_SERIAL TRUE LABELS "benchmark")
        endforeach()
        add_test(NAME benchmark_invalid_args
            COMMAND cmw_benchmark_transport shm --count 0)
        set_tests_properties(benchmark_invalid_args PROPERTIES WILL_FAIL TRUE TIMEOUT 5)
        find_package(Python3 QUIET COMPONENTS Interpreter)
        if(Python3_Interpreter_FOUND)
            add_test(NAME benchmark_node_fanout_csv COMMAND "${Python3_EXECUTABLE}"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/benchmark_fanout_test.py"
                $<TARGET_FILE:cmw_benchmark_node_fanout>)
            set_tests_properties(benchmark_node_fanout_csv PROPERTIES
                TIMEOUT 45 RUN_SERIAL TRUE LABELS "benchmark")
            add_test(NAME benchmark_split_roles COMMAND "${Python3_EXECUTABLE}"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/benchmark_split_test.py"
                $<TARGET_FILE:cmw_benchmark_transport>)
            set_tests_properties(benchmark_split_roles PROPERTIES
                ENVIRONMENT "CMW_PATH=${CMAKE_CURRENT_SOURCE_DIR};CMW_IP=127.0.0.1"
                TIMEOUT 45 RUN_SERIAL TRUE LABELS "benchmark")
        endif()
    endif()
endif()

if(CMW_BUILD_EXAMPLES)
    message(WARNING "CMW_BUILD_EXAMPLES is reserved for the legacy example set")
endif()

