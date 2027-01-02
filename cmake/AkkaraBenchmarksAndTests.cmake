# ==================== Tests ====================
include("${CMAKE_CURRENT_LIST_DIR}/AkkaraClusterTest.cmake")
if (AKKARADB_BUILD_TESTS)
    enable_testing()
    file(MAKE_DIRECTORY "${AKKARADB_TEST_OUTPUT_DIR}")
    add_executable(akkaradb_tls_config_smoke_test benchmarks/smoke/tls_config_smoke_test.cpp)
    target_link_libraries(akkaradb_tls_config_smoke_test PRIVATE akkaradb)
    if(WIN32)
        set_target_properties(akkaradb_tls_config_smoke_test PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
    endif()
    akkaradb_add_isolated_native_test(akkaradb_tls_config_smoke_test akkaradb_tls_config_smoke_test)
endif ()

# ==================== Benchmarks ====================
message(STATUS "Building AkkaraDB benchmarks")

set(AKKARADB_DISKSPD_URL "https://github.com/microsoft/diskspd/releases/latest/download/DiskSpd.zip")
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^[Aa][Rr][Mm]64$")
    set(AKKARADB_DISKSPD_ARCH_SUBDIR "arm64")
elseif (CMAKE_SIZEOF_VOID_P EQUAL 8)
    set(AKKARADB_DISKSPD_ARCH_SUBDIR "amd64")
else ()
    set(AKKARADB_DISKSPD_ARCH_SUBDIR "x86")
endif ()
set(AKKARADB_DISKSPD_WORK_DIR "${CMAKE_BINARY_DIR}/_deps/diskspd")

add_custom_target(akkaradb_prepare_diskspd
        COMMAND ${CMAKE_COMMAND}
        -DDISKSPD_URL=${AKKARADB_DISKSPD_URL}
        -DDISKSPD_ARCH_SUBDIR=${AKKARADB_DISKSPD_ARCH_SUBDIR}
        -DDISKSPD_WORK_DIR=${AKKARADB_DISKSPD_WORK_DIR}
        -DDISKSPD_OUTPUT_DIR=${CMAKE_BINARY_DIR}/bin
        -DDISKSPD_DIST_DIR=${AKKARADB_NATIVE_DIST_DIR}
        -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake/EnsureDiskSpd.cmake"
        COMMENT "Preparing DiskSpd benchmark tool"
)

add_executable(akkaradb_benchmark
        benchmarks/suite/benchmark.cpp
)
add_executable(akkaradb_parallel_memtable_visibility_rate_benchmark
        benchmarks/throughput/parallel_memtable_visibility_rate_benchmark.cpp
)
add_executable(akkaradb_vlog_tool
        benchmarks/tools/akkaradb_vlog_tool.cpp
)
if (MSVC)
    target_compile_options(akkaradb_benchmark PRIVATE /WX-)
else ()
    get_target_property(CURRENT_OPTS akkaradb_benchmark COMPILE_OPTIONS)
    if (CURRENT_OPTS)
        list(REMOVE_ITEM CURRENT_OPTS "-Werror")
        set_target_properties(akkaradb_benchmark PROPERTIES COMPILE_OPTIONS "${CURRENT_OPTS}")
    endif ()
endif ()
target_link_libraries(akkaradb_benchmark PRIVATE akkaradb)
target_link_libraries(akkaradb_parallel_memtable_visibility_rate_benchmark PRIVATE akkaradb)
target_link_libraries(akkaradb_vlog_tool PRIVATE akkaradb)
target_include_directories(akkaradb_benchmark PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks
        ${AKKARADB_INCLUDE_DIR}
        ${AKKENGINE_INCLUDE_DIR}
)
target_include_directories(akkaradb_parallel_memtable_visibility_rate_benchmark PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks
        ${AKKARADB_INCLUDE_DIR}
        ${AKKENGINE_INCLUDE_DIR}
)
target_include_directories(akkaradb_vlog_tool PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks
        ${AKKARADB_INCLUDE_DIR}
        ${AKKENGINE_INCLUDE_DIR}
)
set_target_properties(akkaradb_benchmark PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)
set_target_properties(akkaradb_parallel_memtable_visibility_rate_benchmark PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)
set_target_properties(akkaradb_vlog_tool PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)

set(AKKARADB_API_SMOKE_TEST_TARGETS "")
if (TARGET akkaradb_api AND TARGET akkaradb_api_tcp)
    add_executable(akkaradb_api_server_smoke_test
            benchmarks/api/api_server_smoke_test.cpp
    )
    add_executable(akkaradb_api_server_test
            benchmarks/api/api_server_test.cpp
    )
    add_executable(akkaradb_tcp_api_throughput_benchmark
            benchmarks/api/tcp_api_throughput_benchmark.cpp
    )
    foreach (AKKARADB_API_EXE IN ITEMS
        akkaradb_api_server_smoke_test
        akkaradb_api_server_test
        akkaradb_tcp_api_throughput_benchmark
    )
        if(MSVC)
            target_compile_options(${AKKARADB_API_EXE} PRIVATE /WX-)
        endif()
        target_include_directories(${AKKARADB_API_EXE} PRIVATE
                ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks
                ${AKKARADB_INCLUDE_DIR}
                ${AKKENGINE_INCLUDE_DIR}
        )
        set_target_properties(${AKKARADB_API_EXE} PROPERTIES
                RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
        )
    endforeach ()
    target_link_libraries(akkaradb_api_server_smoke_test PRIVATE akkaradb akkaradb_api akkaradb_api_tcp)
    target_link_libraries(akkaradb_api_server_test PRIVATE akkaradb akkaradb_api akkaradb_api_tcp)
    target_link_libraries(akkaradb_tcp_api_throughput_benchmark PRIVATE akkaradb akkaradb_api akkaradb_api_tcp)
    if (TARGET akkaradb_api_grpc AND DEFINED AKKARADB_GRPC_GENERATED_SOURCES AND DEFINED AKKARADB_GRPC_GENERATED_DIR)
        target_sources(akkaradb_api_server_smoke_test PRIVATE ${AKKARADB_GRPC_GENERATED_SOURCES})
        target_include_directories(akkaradb_api_server_smoke_test SYSTEM PRIVATE
                ${AKKARADB_GRPC_GENERATED_DIR}
                "$<TARGET_PROPERTY:${AKKARADB_GRPCPP_TARGET},INTERFACE_INCLUDE_DIRECTORIES>"
                "$<TARGET_PROPERTY:${AKKARADB_PROTOBUF_TARGET},INTERFACE_INCLUDE_DIRECTORIES>"
        )
        target_link_libraries(akkaradb_api_server_smoke_test PRIVATE akkaradb_api_grpc ${AKKARADB_GRPCPP_TARGET} ${AKKARADB_PROTOBUF_TARGET})
        target_compile_definitions(akkaradb_api_server_smoke_test PRIVATE AKKARADB_TEST_HAS_GRPC)
        add_dependencies(akkaradb_api_server_smoke_test akkaradb_grpc_codegen)
        if (MSVC)
            set_source_files_properties(${AKKARADB_GRPC_GENERATED_SOURCES} PROPERTIES COMPILE_OPTIONS "/WX-")
        endif()
    endif ()
    if(WIN32)
        target_link_libraries(akkaradb_tcp_api_throughput_benchmark PRIVATE ws2_32)
    endif()
    list(APPEND AKKARADB_API_SMOKE_TEST_TARGETS akkaradb_api_server_smoke_test)
endif ()

set(AKKARADB_COMMON_TEST_TARGETS
        akkaradb_atomic_shared_ptr_smoke_test|benchmarks/smoke/atomic_shared_ptr_smoke_test.cpp
        akkaradb_transaction_smoke_test|benchmarks/smoke/transaction_smoke_test.cpp
        akkaradb_arena_smoke_test|benchmarks/smoke/arena_smoke_test.cpp
        akkaradb_socket_smoke_test|benchmarks/smoke/socket_smoke_test.cpp
        akkaradb_memtable_throughput_benchmark|benchmarks/throughput/memtable_throughput_benchmark.cpp
        akkaradb_memtable_scaling_benchmark|benchmarks/throughput/memtable_scaling_benchmark.cpp
        akkaradb_akkengine_bptree_put_benchmark|benchmarks/throughput/akkengine_bptree_put_benchmark.cpp
        akkaradb_akkengine_latency_benchmark|benchmarks/throughput/akkengine_latency_benchmark.cpp
        akkaradb_akkengine_read_scaling_benchmark|benchmarks/throughput/akkengine_read_scaling_benchmark.cpp
        akkaradb_akkengine_range_read_benchmark|benchmarks/throughput/akkengine_range_read_benchmark.cpp
        akkaradb_latency_measurement_smoke_test|benchmarks/smoke/latency_measurement_smoke_test.cpp
        akkaradb_wal_throughput_benchmark|benchmarks/throughput/wal_throughput_benchmark.cpp
        akkaradb_sstable_throughput_benchmark|benchmarks/throughput/sstable_throughput_benchmark.cpp
        akkaradb_sstable_bloom_negative_lookup_benchmark|benchmarks/throughput/sstable_bloom_negative_lookup_benchmark.cpp
        akkaradb_bptree_mutable_concurrency_stress_test|benchmarks/smoke/bptree_mutable_concurrency_stress_test.cpp
        akkaradb_bptree_key_search_smoke_test|benchmarks/smoke/bptree_key_search_smoke_test.cpp
        akkaradb_bptree_insertion_failure_smoke_test|benchmarks/smoke/bptree_insertion_failure_smoke_test.cpp
        akkaradb_art_memtable_regression_test|benchmarks/smoke/art_memtable_regression_test.cpp
        akkaradb_wormhole_memtable_smoke_test|benchmarks/smoke/wormhole_memtable_smoke_test.cpp
        akkaradb_skiplist_key_search_smoke_test|benchmarks/smoke/skiplist_key_search_smoke_test.cpp
        akkaradb_cluster_observability_test|benchmarks/smoke/cluster_observability_test.cpp
        akkaradb_cluster_smoke_test|benchmarks/smoke/cluster_smoke_test.cpp
        akkaradb_memtable_lifecycle_smoke_test|benchmarks/smoke/memtable_lifecycle_smoke_test.cpp
        akkaradb_parallel_memtable_visibility_smoke_test|benchmarks/smoke/parallel_memtable_visibility_smoke_test.cpp
        akkaradb_sequence_reservation_smoke_test|benchmarks/smoke/sequence_reservation_smoke_test.cpp
        akkaradb_memtable_read_routing_smoke_test|benchmarks/smoke/memtable_read_routing_smoke_test.cpp
        akkaradb_aot_query_benchmark|benchmarks/throughput/akkaradb_aot_query_benchmark.cpp
        akkaradb_aot_query_smoke_test|benchmarks/smoke/aot_query_smoke_test.cpp
        akkaradb_packed_table_mutation_smoke_test|benchmarks/smoke/packed_table_mutation_smoke_test.cpp
        akkaradb_immutable_smoke_test|benchmarks/smoke/immutable_smoke_test.cpp
        akkaradb_version_log_admission_visibility_smoke_test|benchmarks/smoke/version_log_admission_visibility_smoke_test.cpp
        akkaradb_version_log_fault_injection_smoke_test|benchmarks/smoke/version_log_fault_injection_smoke_test.cpp
        akkaradb_version_log_recovery_concurrency_smoke_test|benchmarks/smoke/version_log_recovery_concurrency_smoke_test.cpp
        akkaradb_version_log_tool_smoke_test|benchmarks/smoke/version_log_tool_smoke_test.cpp
        akkaradb_engine_recovery_smoke_test|benchmarks/smoke/engine_recovery_smoke_test.cpp
        akkaradb_wal_async_failure_smoke_test|benchmarks/smoke/wal_async_failure_smoke_test.cpp
        akkaradb_sst_snapshot_visibility_smoke_test|benchmarks/smoke/sst_snapshot_visibility_smoke_test.cpp
        akkaradb_sst_resources_smoke_test|benchmarks/smoke/sst_resources_smoke_test.cpp
        akkaradb_sst_memtable_safety_smoke_test|benchmarks/smoke/sst_memtable_safety_smoke_test.cpp
        akkaradb_sst_sequence_order_smoke_test|benchmarks/smoke/sst_sequence_order_smoke_test.cpp
        akkaradb_memtable_snapshot_failure_smoke_test|benchmarks/smoke/memtable_snapshot_failure_smoke_test.cpp
)

set(AKKARADB_QUERY_TEST_PLUGIN "" CACHE FILEPATH "Clang plugin module for rewritten query tests")
set(AKKARADB_QUERY_TEST_CLANGXX "" CACHE FILEPATH "clang++ matching the rewritten query test plugin")
if (AKKARADB_BUILD_TESTS AND AKKARADB_QUERY_TEST_PLUGIN)
    if (NOT EXISTS "${AKKARADB_QUERY_TEST_PLUGIN}" OR NOT EXISTS "${AKKARADB_QUERY_TEST_CLANGXX}")
        message(FATAL_ERROR "Rewritten query tests require the plugin module and its matching clang++")
    endif ()

    set(AKKARADB_QUERY_TEST_REWRITE_ARGS -std=c++23 -fsyntax-only -Wno-c++26-extensions)
    if (WIN32)
        list(APPEND AKKARADB_QUERY_TEST_REWRITE_ARGS -DNOMINMAX -DWIN32_LEAN_AND_MEAN -Wno-ignored-attributes)
    endif ()
    if (NOT AKKARADB_BUILD_SHARED_LIBS)
        list(APPEND AKKARADB_QUERY_TEST_REWRITE_ARGS -DAKKARADB_STATIC)
    endif ()
    foreach (AKKARADB_QUERY_TEST_SPEC IN ITEMS
            akkaradb_aot_query_rewritten_smoke_test|benchmarks/smoke/aot_query_smoke_test.cpp
            akkaradb_aot_query_rewritten_benchmark|benchmarks/throughput/akkaradb_aot_query_benchmark.cpp)
        string(REPLACE "|" ";" AKKARADB_QUERY_TEST_PARTS "${AKKARADB_QUERY_TEST_SPEC}")
        list(GET AKKARADB_QUERY_TEST_PARTS 0 AKKARADB_QUERY_TEST_TARGET)
        list(GET AKKARADB_QUERY_TEST_PARTS 1 AKKARADB_QUERY_TEST_SOURCE)
        set(AKKARADB_QUERY_TEST_SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/${AKKARADB_QUERY_TEST_SOURCE}")
        set(AKKARADB_QUERY_TEST_OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/${AKKARADB_QUERY_TEST_TARGET}.cpp")
        add_custom_command(OUTPUT "${AKKARADB_QUERY_TEST_OUTPUT}"
                COMMAND "${CMAKE_COMMAND}" -E rm -f "${AKKARADB_QUERY_TEST_OUTPUT}"
                COMMAND "${AKKARADB_QUERY_TEST_CLANGXX}" ${AKKARADB_QUERY_TEST_REWRITE_ARGS}
                    -I "${CMAKE_CURRENT_SOURCE_DIR}/benchmarks"
                    "-I$<JOIN:$<TARGET_PROPERTY:akkaradb,INTERFACE_INCLUDE_DIRECTORIES>,;-I>"
                    -MMD -MT "${AKKARADB_QUERY_TEST_OUTPUT}" -MF "${AKKARADB_QUERY_TEST_OUTPUT}.d"
                    -Xclang -load -Xclang "${AKKARADB_QUERY_TEST_PLUGIN}"
                    -Xclang -add-plugin -Xclang akkara-query
                    -Xclang -plugin-arg-akkara-query -Xclang rewrite
                    -Xclang -plugin-arg-akkara-query -Xclang "rewrite-output=${AKKARADB_QUERY_TEST_OUTPUT}"
                    "${AKKARADB_QUERY_TEST_SOURCE}"
                DEPENDS "${AKKARADB_QUERY_TEST_SOURCE}" "${AKKARADB_QUERY_TEST_PLUGIN}"
                DEPFILE "${AKKARADB_QUERY_TEST_OUTPUT}.d"
                COMMAND_EXPAND_LISTS VERBATIM)
        list(APPEND AKKARADB_COMMON_TEST_TARGETS "${AKKARADB_QUERY_TEST_TARGET}|${AKKARADB_QUERY_TEST_OUTPUT}")
    endforeach ()
endif ()

foreach (AKKARADB_TARGET_SPEC IN LISTS AKKARADB_COMMON_TEST_TARGETS)
    string(REPLACE "|" ";" AKKARADB_TARGET_PARTS "${AKKARADB_TARGET_SPEC}")
    list(GET AKKARADB_TARGET_PARTS 0 AKKARADB_TARGET_NAME)
    list(GET AKKARADB_TARGET_PARTS 1 AKKARADB_TARGET_SOURCE)
    add_executable(${AKKARADB_TARGET_NAME} ${AKKARADB_TARGET_SOURCE})
    if(MSVC)
        target_compile_options(${AKKARADB_TARGET_NAME} PRIVATE /WX-)
    endif()
    target_link_libraries(${AKKARADB_TARGET_NAME} PRIVATE akkaradb)
    target_include_directories(${AKKARADB_TARGET_NAME} PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks
            ${AKKARADB_INCLUDE_DIR}
            ${AKKENGINE_INCLUDE_DIR}
    )
    set_target_properties(${AKKARADB_TARGET_NAME} PROPERTIES
            RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
    )
endforeach ()

target_include_directories(akkaradb_socket_smoke_test PRIVATE ${AKKENGINE_PRIVATE_INCLUDE_DIR})
target_include_directories(akkaradb_engine_recovery_smoke_test PRIVATE ${AKKENGINE_PRIVATE_INCLUDE_DIR})
if (WIN32)
    target_link_libraries(akkaradb_socket_smoke_test PRIVATE ws2_32)
endif ()

if (TARGET akkaradb_aot_query_rewritten_smoke_test)
    target_compile_definitions(akkaradb_aot_query_rewritten_smoke_test PRIVATE AKKARADB_EXPECT_AOT_REWRITE)
    target_compile_definitions(akkaradb_aot_query_rewritten_benchmark PRIVATE AKKARADB_EXPECT_AOT_REWRITE)
endif ()

if (WIN32 AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(AMD64|amd64|x86_64|X86_64)$")
    add_executable(akkaradb_windows_cpu_sampler benchmarks/tools/windows_cpu_sampler.cpp)
    target_link_libraries(akkaradb_windows_cpu_sampler PRIVATE dbghelp)
    set_target_properties(akkaradb_windows_cpu_sampler PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
endif ()

# Keep this benchmark runnable when built alone on Windows.
if (WIN32 AND BUILD_SHARED_LIBS)
    add_custom_command(TARGET akkaradb_akkengine_latency_benchmark POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            $<TARGET_FILE:akkaradb> $<TARGET_FILE_DIR:akkaradb_akkengine_latency_benchmark>
    )
    add_custom_command(TARGET akkaradb_akkengine_read_scaling_benchmark POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            $<TARGET_FILE:akkaradb> $<TARGET_FILE_DIR:akkaradb_akkengine_read_scaling_benchmark>
    )
    add_custom_command(TARGET akkaradb_memtable_scaling_benchmark POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            $<TARGET_FILE:akkaradb> $<TARGET_FILE_DIR:akkaradb_memtable_scaling_benchmark>
    )
endif ()
if (AKKARADB_BUILD_TESTS)
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if (Python3_Interpreter_FOUND)
        akkaradb_add_isolated_command(akkaradb_memtable_scaling_benchmark_smoke
                "${Python3_EXECUTABLE}" -B
                ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/smoke/memtable_scaling_benchmark_smoke.py
                $<TARGET_FILE:akkaradb_memtable_scaling_benchmark>
                "@TEST_WORK_DIR@/memtable-scaling-smoke")
        set_tests_properties(akkaradb_memtable_scaling_benchmark_smoke PROPERTIES TIMEOUT 120 LABELS "benchmark;cli")
    endif ()
    akkaradb_add_isolated_command(akkaradb_akkengine_latency_benchmark_smoke
            "${CMAKE_COMMAND}"
            -DBENCHMARK=$<TARGET_FILE:akkaradb_akkengine_latency_benchmark>
            -DWORK_DIR=@TEST_WORK_DIR@/latency-benchmark-smoke
            -P ${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/smoke/akkengine_latency_benchmark_smoke.cmake
    )
    set_tests_properties(akkaradb_akkengine_latency_benchmark_smoke PROPERTIES TIMEOUT 120 LABELS "benchmark;cli")
    akkaradb_add_isolated_command(akkaradb_aot_query_benchmark_smoke
            "$<TARGET_FILE:akkaradb_aot_query_benchmark>" 100 1 32 95)
    set_tests_properties(akkaradb_aot_query_benchmark_smoke PROPERTIES TIMEOUT 30 LABELS "benchmark;query")
    if (TARGET akkaradb_aot_query_rewritten_benchmark)
        akkaradb_add_isolated_command(akkaradb_aot_query_rewritten_benchmark_smoke
                "$<TARGET_FILE:akkaradb_aot_query_rewritten_benchmark>" 100 1 32 95)
        set_tests_properties(akkaradb_aot_query_rewritten_benchmark_smoke PROPERTIES TIMEOUT 30 LABELS "benchmark;query")
    endif ()
endif ()

# Exercise the internal record factories without adding shared-library exports.
target_sources(akkaradb_sst_memtable_safety_smoke_test PRIVATE
        akkara/akkengine/src/core/record/OwnedRecord.cpp
)

# Compile the coordinator into the test so allocation failures also reach it
# when the engine is a Windows DLL. Backends still use the normal library.
target_sources(akkaradb_memtable_snapshot_failure_smoke_test PRIVATE
        akkara/akkengine/src/engine/memtable/MemTable.cpp
)
target_compile_definitions(akkaradb_memtable_snapshot_failure_smoke_test PRIVATE AKKARADB_STATIC)

# Keep arena allocation in this executable so failure injection reaches splits
# even when the engine is built as a Windows DLL.
target_sources(akkaradb_bptree_insertion_failure_smoke_test PRIVATE
        akkara/akkengine/src/engine/memtable/BPTreeMemTable.cpp
        akkara/akkengine/src/core/buffer/BufferArena.cpp
        akkara/akkengine/src/core/record/OwnedRecord.cpp
        akkara/akkengine/src/core/record/KeyFingerprint.cpp
)
target_compile_definitions(akkaradb_bptree_insertion_failure_smoke_test PRIVATE AKKARADB_STATIC)

target_sources(akkaradb_art_memtable_regression_test PRIVATE
        akkara/akkengine/src/engine/memtable/ARTMemTable.cpp
        akkara/akkengine/src/core/buffer/BufferArena.cpp
        akkara/akkengine/src/core/record/OwnedRecord.cpp
        akkara/akkengine/src/core/record/KeyFingerprint.cpp
)
target_compile_definitions(akkaradb_art_memtable_regression_test PRIVATE AKKARADB_STATIC)

target_sources(akkaradb_wormhole_memtable_smoke_test PRIVATE
        akkara/akkengine/src/engine/memtable/WormholeMemTable.cpp
        akkara/akkengine/src/core/buffer/BufferArena.cpp
        akkara/akkengine/src/core/record/OwnedRecord.cpp
        akkara/akkengine/src/core/record/KeyFingerprint.cpp
)
target_compile_definitions(akkaradb_wormhole_memtable_smoke_test PRIVATE AKKARADB_STATIC)

# MSVC debug containers allocate iterator proxies in noexcept constructors.
# Allocation-failure tests must be able to observe std::bad_alloc.
if (MSVC)
    target_compile_definitions(akkaradb_wormhole_memtable_smoke_test PRIVATE _ITERATOR_DEBUG_LEVEL=0)
    target_compile_definitions(akkaradb_memtable_snapshot_failure_smoke_test PRIVATE _ITERATOR_DEBUG_LEVEL=0)
endif ()

add_dependencies(akkaradb_memtable_throughput_benchmark akkaradb_prepare_diskspd)
add_dependencies(akkaradb_sstable_throughput_benchmark akkaradb_prepare_diskspd)

add_custom_command(TARGET akkaradb_memtable_throughput_benchmark POST_BUILD
        COMMAND ${CMAKE_COMMAND} -E make_directory "${AKKARADB_NATIVE_DIST_DIR}"
        COMMAND ${CMAKE_COMMAND} -E copy_if_different
        $<TARGET_FILE:akkaradb_memtable_throughput_benchmark>
        "${AKKARADB_NATIVE_DIST_DIR}/$<TARGET_FILE_NAME:akkaradb_memtable_throughput_benchmark>"
        COMMENT "Copying memtable throughput benchmark to dist/native/${AKKARADB_RELEASE_VERSION}"
)

add_custom_command(TARGET akkaradb_sstable_throughput_benchmark POST_BUILD
        COMMAND ${CMAKE_COMMAND} -E make_directory "${AKKARADB_NATIVE_DIST_DIR}"
        COMMAND ${CMAKE_COMMAND} -E copy_if_different
        $<TARGET_FILE:akkaradb_sstable_throughput_benchmark>
        "${AKKARADB_NATIVE_DIST_DIR}/$<TARGET_FILE_NAME:akkaradb_sstable_throughput_benchmark>"
        COMMENT "Copying sstable throughput benchmark to dist/native/${AKKARADB_RELEASE_VERSION}"
)

target_link_libraries(akkaradb_cluster_smoke_test PRIVATE akkaradb_cluster OpenSSL::SSL OpenSSL::Crypto)
target_include_directories(akkaradb_cluster_smoke_test PRIVATE ${AKKENGINE_PRIVATE_INCLUDE_DIR})
target_link_libraries(akkaradb_cluster_observability_test PRIVATE akkaradb_cluster)
add_custom_target(akkaradb_cluster_soak
        COMMAND $<TARGET_FILE:akkaradb_cluster_smoke_test> --soak 0xA44A5EED 1
        DEPENDS akkaradb_cluster_smoke_test
        USES_TERMINAL
        COMMENT "Running deterministic cluster crash/latency/disconnect/leader/snapshot/transfer soak"
)
if (WIN32)
    target_link_libraries(akkaradb_cluster_smoke_test PRIVATE ws2_32)
    target_link_libraries(akkaradb_cluster_observability_test PRIVATE ws2_32)
endif ()

if (WIN32 AND BUILD_SHARED_LIBS)
    add_custom_command(TARGET akkaradb_benchmark POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            $<TARGET_FILE:akkaradb>
            $<TARGET_FILE_DIR:akkaradb_benchmark>
            COMMENT "Copying akkaradb.dll to benchmark executable directory"
    )
    add_custom_command(TARGET akkaradb_vlog_tool POST_BUILD
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
            $<TARGET_FILE:akkaradb>
            $<TARGET_FILE_DIR:akkaradb_vlog_tool>
            COMMENT "Copying akkaradb.dll to VLog tool executable directory"
    )
endif()

set(AKKARADB_SMOKE_TEST_TARGETS
        akkaradb_atomic_shared_ptr_smoke_test
        akkaradb_bptree_key_search_smoke_test
        akkaradb_bptree_insertion_failure_smoke_test
        akkaradb_art_memtable_regression_test
        akkaradb_wormhole_memtable_smoke_test
        akkaradb_skiplist_key_search_smoke_test
        akkaradb_latency_measurement_smoke_test
        akkaradb_transaction_smoke_test
        akkaradb_arena_smoke_test
        akkaradb_socket_smoke_test
        akkaradb_bptree_mutable_concurrency_stress_test
        akkaradb_cluster_observability_test
        akkaradb_cluster_smoke_test
        akkaradb_memtable_lifecycle_smoke_test
        akkaradb_parallel_memtable_visibility_smoke_test
        akkaradb_sequence_reservation_smoke_test
        akkaradb_memtable_read_routing_smoke_test
        akkaradb_aot_query_smoke_test
        akkaradb_packed_table_mutation_smoke_test
        akkaradb_immutable_smoke_test
        akkaradb_version_log_admission_visibility_smoke_test
        akkaradb_version_log_fault_injection_smoke_test
        akkaradb_version_log_recovery_concurrency_smoke_test
        akkaradb_version_log_tool_smoke_test
        akkaradb_engine_recovery_smoke_test
        akkaradb_wal_async_failure_smoke_test
        akkaradb_sst_snapshot_visibility_smoke_test
        akkaradb_sst_resources_smoke_test
        akkaradb_sst_memtable_safety_smoke_test
        akkaradb_sst_sequence_order_smoke_test
        akkaradb_memtable_snapshot_failure_smoke_test
)
list(APPEND AKKARADB_SMOKE_TEST_TARGETS ${AKKARADB_API_SMOKE_TEST_TARGETS})
if (TARGET akkaradb_aot_query_rewritten_smoke_test)
    list(APPEND AKKARADB_SMOKE_TEST_TARGETS akkaradb_aot_query_rewritten_smoke_test)
endif ()

if (AKKARADB_BUILD_TESTS)
    if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
        # Compile the RNG source into this test so the linker can wrap its libc calls in shared builds too.
        add_executable(akkaradb_random_smoke_test
                benchmarks/smoke/random_smoke_test.cpp
                "${AKKENGINE_SRC_DIR}/crypto/Random.cpp"
        )
        target_include_directories(akkaradb_random_smoke_test PRIVATE ${AKKARADB_INCLUDE_DIR} ${AKKENGINE_INCLUDE_DIR})
        target_link_libraries(akkaradb_random_smoke_test PRIVATE akkaradb_monocypher)
        target_link_options(akkaradb_random_smoke_test PRIVATE "LINKER:--wrap=getrandom" "LINKER:--wrap=read")
        list(APPEND AKKARADB_SMOKE_TEST_TARGETS akkaradb_random_smoke_test)
    endif ()
    add_custom_target(akkaradb_tests DEPENDS ${AKKARADB_SMOKE_TEST_TARGETS}
            akkaradb_akkengine_latency_benchmark akkaradb_memtable_scaling_benchmark akkaradb_aot_query_benchmark)
    foreach (AKKARADB_TEST_TARGET IN LISTS AKKARADB_SMOKE_TEST_TARGETS)
        if (WIN32)
            # Linkers and vcpkg app-local deployment may write DLLs beside the
            # executable concurrently. Each test owns its runtime directory.
            set(test_output "${AKKARADB_TEST_OUTPUT_DIR}/${AKKARADB_TEST_TARGET}/$<CONFIG>")
        else ()
            set(test_output "${AKKARADB_TEST_OUTPUT_DIR}")
        endif ()
        set_target_properties(${AKKARADB_TEST_TARGET} PROPERTIES
                RUNTIME_OUTPUT_DIRECTORY "${test_output}"
        )
        if (AKKARADB_TEST_TARGET STREQUAL "akkaradb_cluster_smoke_test")
            akkaradb_add_cluster_test(${AKKARADB_TEST_TARGET} --cluster-smoke-first)
        elseif (AKKARADB_TEST_TARGET STREQUAL "akkaradb_cluster_observability_test" OR
                AKKARADB_TEST_TARGET STREQUAL "akkaradb_socket_smoke_test" OR
                AKKARADB_TEST_TARGET STREQUAL "akkaradb_api_server_smoke_test")
            akkaradb_add_isolated_cluster_test(${AKKARADB_TEST_TARGET} ${AKKARADB_TEST_TARGET})
        else ()
            akkaradb_add_isolated_native_test(${AKKARADB_TEST_TARGET} ${AKKARADB_TEST_TARGET})
        endif ()
        if (WIN32 AND BUILD_SHARED_LIBS)
            # Refresh DLLs even when an implementation changes without an
            # import-library change, which need not relink the executable.
            set(runtime_targets akkaradb ${AKKARADB_INSTALL_PLUGIN_TARGETS})
            set(copy_commands)
            set(runtime_files)
            foreach (runtime_target IN LISTS runtime_targets)
                list(APPEND runtime_files "$<TARGET_FILE:${runtime_target}>")
                list(APPEND copy_commands COMMAND "${CMAKE_COMMAND}" -E copy_if_different
                        "$<TARGET_FILE:${runtime_target}>" "${test_output}/")
            endforeach ()
            set(runtime_stamp "${test_output}/.runtime-ready")
            add_custom_command(OUTPUT "${runtime_stamp}"
                    COMMAND "${CMAKE_COMMAND}" -E make_directory "${test_output}"
                    ${copy_commands}
                    COMMAND "${CMAKE_COMMAND}" -E touch "${runtime_stamp}"
                    DEPENDS ${runtime_targets} ${runtime_files}
                    VERBATIM)
            add_custom_target(${AKKARADB_TEST_TARGET}_runtime DEPENDS "${runtime_stamp}")
            add_dependencies(${AKKARADB_TEST_TARGET} ${AKKARADB_TEST_TARGET}_runtime)
        endif ()
    endforeach ()
    set_tests_properties(akkaradb_socket_smoke_test PROPERTIES TIMEOUT 30)
    if (TARGET akkaradb_aot_query_rewritten_benchmark)
        add_dependencies(akkaradb_tests akkaradb_aot_query_rewritten_benchmark)
    endif ()
    set_tests_properties(akkaradb_aot_query_smoke_test PROPERTIES LABELS "query" TIMEOUT 60)
    if (TARGET akkaradb_aot_query_rewritten_smoke_test)
        set_tests_properties(akkaradb_aot_query_rewritten_smoke_test PROPERTIES LABELS "query" TIMEOUT 60)
    endif ()
    set_tests_properties(akkaradb_cluster_observability_test PROPERTIES LABELS "cluster;observability" TIMEOUT 300)
    akkaradb_add_cluster_test(akkaradb_cluster_smoke_tail_test --cluster-smoke-tail)
    set_tests_properties(akkaradb_cluster_smoke_tail_test PROPERTIES TIMEOUT 3600)
    akkaradb_add_cluster_test(akkaradb_cluster_stripe_concurrent_reads_test --stripe-concurrency)
    set_tests_properties(akkaradb_cluster_stripe_concurrent_reads_test PROPERTIES
            LABELS "cluster;stripe;concurrency;recovery" TIMEOUT 240 RUN_SERIAL TRUE)
    akkaradb_add_cluster_test(akkaradb_cluster_memory_only_snapshot_test --memory-only-snapshot)
    set_tests_properties(akkaradb_cluster_memory_only_snapshot_test PROPERTIES LABELS "cluster;memtable;regression" TIMEOUT 120 RUN_SERIAL TRUE)
    akkaradb_add_cluster_test(akkaradb_raft_learners_test --raft-learners)
    akkaradb_add_cluster_test(akkaradb_mirror_fencing_test --mirror-fencing)
    akkaradb_add_cluster_test(akkaradb_mirror_recovery_test --mirror-recovery)
    set_tests_properties(akkaradb_mirror_recovery_test PROPERTIES LABELS "cluster;mirror;recovery" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_cluster_routing_test --routing)
    akkaradb_add_cluster_test(akkaradb_mirror_write_preparation_test --mirror-write-preparation)
    set_tests_properties(akkaradb_mirror_write_preparation_test PROPERTIES LABELS "cluster;mirror;regression" TIMEOUT 60)
    akkaradb_add_cluster_test(akkaradb_cluster_performance_test --cluster-performance)
    set_tests_properties(akkaradb_cluster_performance_test PROPERTIES LABELS "cluster;performance;concurrency" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_raft_prevote_test --raft-prevote)
    akkaradb_add_cluster_test(akkaradb_raft_contract_test --raft-contract)
    akkaradb_add_cluster_test(akkaradb_raft_storage_contract_test --raft-storage-contract)
    akkaradb_add_cluster_test(akkaradb_partition_recovery_safety_test --partition-recovery-safety)
    akkaradb_add_cluster_test(akkaradb_transaction_term_safety_test --transaction-term-safety)
    set_tests_properties(akkaradb_partition_recovery_safety_test akkaradb_transaction_term_safety_test
            PROPERTIES LABELS "cluster;consistency;regression" TIMEOUT 240)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_storage_test --transaction-storage-case mirror)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_duplicate_finish_test --transaction-duplicate-finish)
    set_tests_properties(akkaradb_cluster_transaction_duplicate_finish_test PROPERTIES
            LABELS "cluster;transactions;raft;regression" TIMEOUT 120 PROCESSORS 4)
    foreach (case IN ITEMS partitioned blobs seal)
        akkaradb_add_cluster_test(akkaradb_cluster_transaction_storage_${case}_test --transaction-storage-case ${case})
        set_tests_properties(akkaradb_cluster_transaction_storage_${case}_test PROPERTIES
                LABELS "cluster;transactions;storage;${case}" TIMEOUT 720 PROCESSORS 6)
    endforeach ()
    # The suites run four and three durable three-node fixtures respectively.
    set_tests_properties(akkaradb_cluster_transaction_storage_test PROPERTIES LABELS "cluster;transactions;consistency;regression" TIMEOUT 720)
    akkaradb_add_cluster_test(akkaradb_stripe_storage_test --stripe-storage-contract)
    set_tests_properties(akkaradb_stripe_storage_test PROPERTIES LABELS "cluster;stripe;consistency;regression" TIMEOUT 240)
    set_tests_properties(akkaradb_raft_storage_contract_test PROPERTIES LABELS "cluster;raft;consistency;regression" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_raft_snapshot_boundary_test --raft-snapshot-boundary)
    set_tests_properties(akkaradb_raft_snapshot_boundary_test PROPERTIES LABELS "cluster;raft;snapshot;recovery" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_raft_snapshot_integrity_test --raft-snapshot-integrity)
    set_tests_properties(akkaradb_raft_snapshot_integrity_test PROPERTIES LABELS "cluster;raft;snapshot;consistency" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_stripe_read_consistency_test --stripe-read-consistency)
    set_tests_properties(akkaradb_stripe_read_consistency_test PROPERTIES LABELS "cluster;stripe;consistency" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_raft_transaction_policy_test --raft-transaction-policy)
    set_tests_properties(akkaradb_raft_transaction_policy_test PROPERTIES LABELS "cluster;raft;transactions;compatibility" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_cluster_p1_regressions_test --cluster-p1-regressions)
    akkaradb_add_cluster_test(akkaradb_cluster_recovery_fencing_test --cluster-recovery-fencing)
    set_tests_properties(akkaradb_cluster_recovery_fencing_test PROPERTIES LABELS "cluster;replication;stripe;consistency;recovery;regression" TIMEOUT 120)
    akkaradb_add_cluster_test(akkaradb_raft_sequence_gap_test --raft-sequence-gap)
    akkaradb_add_cluster_test(akkaradb_cluster_read_apply_order_test --cluster-read-apply-order)
    set_tests_properties(akkaradb_raft_sequence_gap_test akkaradb_cluster_read_apply_order_test
            PROPERTIES LABELS "cluster;raft;transactions;regression" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_cluster_integrity_test --cluster-integrity)
    akkaradb_add_cluster_test(akkaradb_cluster_runtime_regressions_test --cluster-runtime-regressions)
    akkaradb_add_cluster_test(akkaradb_raft_election_timing_test --raft-election-timing)
    # Subsecond RPC deadline assertions require an idle host.
    set_tests_properties(akkaradb_raft_election_timing_test PROPERTIES LABELS "cluster;raft;deadline" RUN_SERIAL TRUE TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_cluster_tls_test --cluster-tls)
    set_tests_properties(akkaradb_cluster_tls_test PROPERTIES LABELS "cluster;tls;regression" TIMEOUT 30)
    set_tests_properties(akkaradb_cluster_runtime_regressions_test PROPERTIES LABELS "cluster;raft;replication;regression" TIMEOUT 60)
    akkaradb_add_cluster_test(akkaradb_raft_state_recovery_test --raft-state-recovery)
    akkaradb_add_cluster_test(akkaradb_stripe_state_recovery_test --stripe-state-recovery)
    set_tests_properties(akkaradb_stripe_state_recovery_test PROPERTIES LABELS "cluster;stripe;recovery;regression" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_nonraft_close_ack_test --nonraft-close-ack)
    akkaradb_add_cluster_test(akkaradb_raft_apply_recovery_test --raft-apply-recovery)
    set_tests_properties(akkaradb_nonraft_close_ack_test akkaradb_raft_apply_recovery_test
            PROPERTIES LABELS "cluster;replication;recovery;history;regression" TIMEOUT 120)
    set_tests_properties(akkaradb_raft_state_recovery_test PROPERTIES LABELS "cluster;raft;recovery;regression" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_stripe_history_migration_test --stripe-history-migration)
    set_tests_properties(akkaradb_stripe_history_migration_test PROPERTIES LABELS "cluster;stripe;history;regression" TIMEOUT 180)
    set_tests_properties(akkaradb_cluster_integrity_test PROPERTIES LABELS "cluster;replication;transactions;history" TIMEOUT 240)
    akkaradb_add_cluster_test(akkaradb_cluster_connection_deadline_test --cluster-connection-deadline)
    akkaradb_add_cluster_test(akkaradb_nonraft_liveness_test --nonraft-liveness)
    set_tests_properties(akkaradb_nonraft_liveness_test PROPERTIES LABELS "cluster;replication;liveness;deadline" RUN_SERIAL TRUE TIMEOUT 300)
    set_tests_properties(akkaradb_cluster_connection_deadline_test PROPERTIES
            LABELS "cluster;raft;replication;deadline;shutdown" TIMEOUT 30 RUN_SERIAL TRUE)
    set_tests_properties(akkaradb_cluster_p1_regressions_test PROPERTIES LABELS "cluster;stripe;raft;regression;deadline" TIMEOUT 180)
    set_tests_properties(akkaradb_raft_contract_test PROPERTIES LABELS "cluster;raft;transactions;concurrency" TIMEOUT 240)
    akkaradb_add_cluster_test(akkaradb_cluster_queries_test --cluster-queries-core)
    foreach (transport IN ITEMS plain secure)
        if (transport STREQUAL "secure")
            set(secure 1)
        else ()
            set(secure 0)
        endif ()
        foreach (mode_spec IN ITEMS "mirror|1|0" "partitioned|2|0" "stripe|3|0" "raft|1|1")
            string(REPLACE "|" ";" parts "${mode_spec}")
            list(GET parts 0 mode_name)
            list(GET parts 1 mode)
            list(GET parts 2 raft)
            set(test_name akkaradb_cluster_queries_${mode_name}_${transport}_test)
            akkaradb_add_cluster_test(${test_name} --cluster-query-one ${mode} ${raft} ${secure})
            set_tests_properties(${test_name} PROPERTIES LABELS "cluster;queries;${transport}" TIMEOUT 300)
        endforeach ()
    endforeach ()
    akkaradb_add_cluster_test(akkaradb_cluster_authority_contract_test --authority-contract)
    akkaradb_add_cluster_test(akkaradb_stripe_parallelism_test --stripe-parallelism)
    set_tests_properties(akkaradb_stripe_parallelism_test PROPERTIES LABELS "cluster;stripe;concurrency" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_raft_log_delta_test --raft-log-delta)
    set_tests_properties(akkaradb_raft_log_delta_test PROPERTIES LABELS "cluster;raft;recovery" TIMEOUT 120)
    akkaradb_add_cluster_test(akkaradb_raft_log_retention_test --raft-log-retention)
    set_tests_properties(akkaradb_raft_log_retention_test PROPERTIES LABELS "cluster;raft;recovery;history" TIMEOUT 240)
    akkaradb_add_cluster_test(akkaradb_cluster_partition_placement_test --partition-placement-core)
    foreach (transport IN ITEMS plain secure)
        akkaradb_add_cluster_test(akkaradb_partition_bounded_storage_${transport}_test --partition-bounded-storage-${transport})
        set_tests_properties(akkaradb_partition_bounded_storage_${transport}_test PROPERTIES
                LABELS "cluster;partition;storage;recovery" TIMEOUT 300)
    endforeach ()
    akkaradb_add_cluster_test(akkaradb_cluster_placement_options_test --placement-options-core)
    set_tests_properties(akkaradb_cluster_placement_options_test PROPERTIES LABELS "cluster;placement;deadline" TIMEOUT 360)
    foreach (transport IN ITEMS plain secure)
        akkaradb_add_cluster_test(akkaradb_cluster_stripe_placement_${transport}_test --placement-options-${transport})
        set_tests_properties(akkaradb_cluster_stripe_placement_${transport}_test PROPERTIES
                LABELS "cluster;stripe;placement;deadline;${transport}" TIMEOUT 360 RUN_SERIAL TRUE)
    endforeach ()
    akkaradb_add_cluster_test(akkaradb_cluster_partition_raft_test --partition-raft)
    akkaradb_add_cluster_test(akkaradb_stripe_online_placement_test --stripe-online)
    set_tests_properties(akkaradb_stripe_online_placement_test PROPERTIES LABELS "cluster;stripe;placement;recovery" TIMEOUT 480)
    akkaradb_add_cluster_test(akkaradb_stripe_crash_recovery_test --stripe-crash-recovery)
    set_tests_properties(akkaradb_stripe_crash_recovery_test PROPERTIES LABELS "cluster;stripe;recovery" TIMEOUT 300)
    akkaradb_add_cluster_test(akkaradb_cluster_partition_query_parallelism_test --partition-query-parallelism)
    akkaradb_add_cluster_test(akkaradb_cluster_availability_options_test --availability-options)
    set_tests_properties(akkaradb_cluster_availability_options_test PROPERTIES LABELS "cluster;stripe;availability" TIMEOUT 30)
    foreach(availability_case parity-plain parity-secure mirrors-plain mirrors-secure multiple-spares)
        akkaradb_add_cluster_test(akkaradb_cluster_availability_${availability_case}_test --availability-${availability_case})
        set_tests_properties(akkaradb_cluster_availability_${availability_case}_test PROPERTIES LABELS "cluster;stripe;availability" TIMEOUT 90)
    endforeach()
    set_tests_properties(akkaradb_cluster_partition_query_parallelism_test PROPERTIES LABELS "cluster;partition;queries;concurrency" TIMEOUT 90)
    set_tests_properties(akkaradb_cluster_partition_raft_test PROPERTIES LABELS "cluster;partition;raft" TIMEOUT 600)
    set_tests_properties(akkaradb_cluster_partition_placement_test PROPERTIES LABELS "cluster;partition;placement" TIMEOUT 300)
    akkaradb_add_cluster_test(akkaradb_cluster_query_delivery_test --query-delivery)
    akkaradb_add_cluster_test(akkaradb_cluster_transactions_test --cluster-transactions-one 0 0)
    akkaradb_add_cluster_test(akkaradb_cluster_transactions_partitioned_plain_test --cluster-transactions-one 1 0)
    akkaradb_add_cluster_test(akkaradb_cluster_transactions_partitioned_secure_test --cluster-transactions-one 1 1)
    set_tests_properties(akkaradb_cluster_transactions_partitioned_plain_test akkaradb_cluster_transactions_partitioned_secure_test
            PROPERTIES LABELS "cluster;transactions;recovery;queries" TIMEOUT 600)
    set_tests_properties(akkaradb_cluster_transactions_test PROPERTIES LABELS "cluster;transactions;recovery;queries" TIMEOUT 600)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_visibility_test --cluster-transactions-visibility)
    set_tests_properties(akkaradb_cluster_transaction_visibility_test PROPERTIES LABELS "cluster;transactions" TIMEOUT 60)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_capacity_test --cluster-transactions-capacity)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_concurrency_test --cluster-transactions-concurrency-plain)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_concurrency_secure_test --cluster-transactions-concurrency-secure)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_unused_partition_test --cluster-transactions-unused-failure)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_concurrent_capacity_test --cluster-transactions-concurrent-capacity)
    set_tests_properties(akkaradb_cluster_transaction_concurrency_secure_test akkaradb_cluster_transaction_unused_partition_test akkaradb_cluster_transaction_concurrent_capacity_test PROPERTIES LABELS "cluster;transactions;concurrency;recovery" TIMEOUT 360)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_reservations_test --cluster-transactions-reservations)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_prepare_scaling_test --cluster-transactions-prepare-scaling)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_recovery_fairness_test --cluster-transactions-recovery-fairness)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_prepared_snapshot_test --cluster-transactions-prepared-snapshot)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_prepare_integrity_test --cluster-transactions-prepare-integrity)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_expired_reservation_test --cluster-transactions-expired-reservation)
    set_tests_properties(akkaradb_cluster_transaction_expired_reservation_test PROPERTIES LABELS "cluster;transactions;recovery" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_cluster_node_incoming_resources_test --node-resources-incoming)
    set_tests_properties(akkaradb_cluster_node_incoming_resources_test PROPERTIES LABELS "cluster;raft;resources" TIMEOUT 90)
    set_tests_properties(akkaradb_cluster_transaction_prepare_scaling_test akkaradb_cluster_transaction_recovery_fairness_test akkaradb_cluster_transaction_prepared_snapshot_test akkaradb_cluster_transaction_prepare_integrity_test PROPERTIES LABELS "cluster;transactions;concurrency;recovery" TIMEOUT 240)
    set_tests_properties(akkaradb_cluster_transaction_reservations_test PROPERTIES LABELS "cluster;transactions;recovery" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_cluster_fault_domains_test --fault-domains)
    akkaradb_add_cluster_test(akkaradb_cluster_failure_retention_test --cluster-failure-retention)
    akkaradb_add_cluster_test(akkaradb_cluster_retained_requests_test --cluster-retained-requests)
    akkaradb_add_cluster_test(akkaradb_cluster_retained_transactions_test --cluster-retained-transactions)
    set_tests_properties(akkaradb_cluster_failure_retention_test PROPERTIES LABELS "cluster;raft;requests;snapshot" TIMEOUT 90)
    set_tests_properties(akkaradb_cluster_retained_requests_test akkaradb_cluster_retained_transactions_test PROPERTIES LABELS "cluster;raft;requests;transactions;recovery" TIMEOUT 600)
    set_tests_properties(akkaradb_cluster_retained_transactions_test PROPERTIES TIMEOUT 3600)
    akkaradb_add_cluster_test(akkaradb_cluster_request_retention_test --request-retention)
    akkaradb_add_cluster_test(akkaradb_cluster_local_request_test --local-request-application)
    set_tests_properties(akkaradb_cluster_local_request_test PROPERTIES LABELS "cluster;requests;storage;recovery" TIMEOUT 90)
    set_tests_properties(akkaradb_cluster_request_retention_test PROPERTIES LABELS "cluster;requests;storage" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_cluster_nonraft_request_storage_test --nonraft-request-storage)
    akkaradb_add_cluster_test(akkaradb_cluster_reconnect_durable_ack_test --reconnect-durable-ack)
    akkaradb_add_cluster_test(akkaradb_cluster_rollback_catchup_history_test --rollback-catchup-history)
    set_tests_properties(akkaradb_cluster_reconnect_durable_ack_test akkaradb_cluster_rollback_catchup_history_test
        PROPERTIES LABELS "cluster;replication;recovery;regression" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_cluster_request_authority_membership_test --request-authority-membership)
    set_tests_properties(akkaradb_cluster_request_authority_membership_test PROPERTIES LABELS "cluster;requests;membership;recovery" TIMEOUT 180)
    set_tests_properties(akkaradb_cluster_nonraft_request_storage_test PROPERTIES LABELS "cluster;requests;storage" TIMEOUT 90)
    akkaradb_add_cluster_test(akkaradb_cluster_nonraft_requests_test --nonraft-requests)
    set_tests_properties(akkaradb_cluster_nonraft_requests_test PROPERTIES LABELS "cluster;requests;recovery" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_cluster_write_outcomes_test --write-outcomes)
    set_tests_properties(akkaradb_cluster_fault_domains_test PROPERTIES LABELS "cluster;placement;fault-domains" TIMEOUT 90)
    set_tests_properties(akkaradb_cluster_write_outcomes_test PROPERTIES LABELS "cluster;raft;retry;outcome" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_cluster_node_resources_test --node-resources-core)
    foreach (transport IN ITEMS plain secure)
        akkaradb_add_cluster_test(akkaradb_cluster_node_resources_partition_${transport}_test --node-resources-partition-${transport})
        set_tests_properties(akkaradb_cluster_node_resources_partition_${transport}_test PROPERTIES
                LABELS "cluster;resources;concurrency;${transport}" TIMEOUT 300 PROCESSORS 6)
    endforeach ()
    akkaradb_add_cluster_test(akkaradb_cluster_node_resources_transfer_test --node-resources-transfer)
    set_tests_properties(akkaradb_cluster_node_resources_transfer_test PROPERTIES LABELS "cluster;resources;transfer" TIMEOUT 240)
    set_tests_properties(akkaradb_cluster_node_resources_test PROPERTIES LABELS "cluster;resources;concurrency" TIMEOUT 180)
    set_tests_properties(akkaradb_cluster_transaction_concurrency_test PROPERTIES LABELS "cluster;transactions;concurrency;recovery" TIMEOUT 360)
    set_tests_properties(akkaradb_cluster_transaction_capacity_test PROPERTIES LABELS "cluster;transactions" TIMEOUT 120)
    set(recovery_points after_prepare_chunk after_prepare_metadata after_prepare_checkpoint before_decision after_decision after_apply_record)
    foreach (point IN LISTS recovery_points)
        set(test_name akkaradb_cluster_transaction_recovery_${point}_test)
        akkaradb_add_cluster_test(${test_name} --cluster-transactions-recovery-one cluster_transaction.${point})
        set_tests_properties(${test_name} PROPERTIES LABELS "cluster;transactions;recovery" TIMEOUT 240 PROCESSORS 6)
    endforeach ()
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_snapshot_test --cluster-transactions-snapshots)
    set_tests_properties(akkaradb_cluster_transaction_snapshot_test PROPERTIES LABELS "cluster;transactions;snapshot" TIMEOUT 240)
    set_tests_properties(akkaradb_cluster_query_delivery_test PROPERTIES LABELS "cluster;queries;streaming;history" TIMEOUT 180)
    akkaradb_add_cluster_test(akkaradb_cluster_query_resource_test --query-resources)
    akkaradb_add_cluster_test(akkaradb_cluster_global_query_conflicts_test --global-query-conflicts)
    set_tests_properties(akkaradb_cluster_global_query_conflicts_test PROPERTIES LABELS "cluster;queries;consistency" TIMEOUT 240)
    akkaradb_add_cluster_test(akkaradb_cluster_transaction_recovery_diagnostics_test --transaction-recovery-diagnostics)
    set_tests_properties(akkaradb_cluster_transaction_recovery_diagnostics_test PROPERTIES LABELS "cluster;transactions;observability" TIMEOUT 120)
    akkaradb_add_cluster_test(akkaradb_cluster_global_queries_test --global-query-consistency)
    set_tests_properties(akkaradb_cluster_global_queries_test PROPERTIES LABELS "cluster;queries;consistency" TIMEOUT 240)
    foreach(mode IN ITEMS mirror stripe projection modules)
        akkaradb_add_cluster_test(akkaradb_cluster_global_query_${mode}_test --global-query-${mode})
        set_tests_properties(akkaradb_cluster_global_query_${mode}_test PROPERTIES LABELS "cluster;queries;consistency" TIMEOUT 240)
    endforeach()
    akkaradb_add_cluster_test(akkaradb_cluster_global_query_delivery_test --global-query-delivery-one prepared)
    set_tests_properties(akkaradb_cluster_global_query_delivery_test PROPERTIES LABELS "cluster;queries;consistency" TIMEOUT 300)
    foreach (case IN ITEMS streaming partitioned paired secondary)
        akkaradb_add_cluster_test(akkaradb_cluster_global_query_delivery_${case}_test --global-query-delivery-one ${case})
        set_tests_properties(akkaradb_cluster_global_query_delivery_${case}_test PROPERTIES
                LABELS "cluster;queries;consistency;${case}" TIMEOUT 300 PROCESSORS 6)
    endforeach ()
    set_tests_properties(akkaradb_cluster_query_resource_test PROPERTIES LABELS "cluster;queries;deadline" TIMEOUT 180)
    set_tests_properties(akkaradb_cluster_authority_contract_test PROPERTIES LABELS "cluster;fencing;contract" TIMEOUT 180)
    set_tests_properties(akkaradb_cluster_queries_test PROPERTIES LABELS "cluster;queries" TIMEOUT 600)
    set_tests_properties(akkaradb_raft_prevote_test PROPERTIES LABELS "cluster;raft;prevote" TIMEOUT 180)
    set_tests_properties(akkaradb_cluster_routing_test PROPERTIES LABELS "cluster;routing" TIMEOUT 240)
    set_tests_properties(akkaradb_mirror_fencing_test PROPERTIES LABELS "cluster;mirror;fencing" TIMEOUT 300)
    set_tests_properties(akkaradb_raft_learners_test PROPERTIES LABELS "cluster;raft;learners" TIMEOUT 240)
    # The latency benchmark measures host timing and needs an idle runner.
    set_tests_properties(akkaradb_cluster_smoke_test PROPERTIES TIMEOUT 3600)
    set_tests_properties(akkaradb_akkengine_latency_benchmark_smoke PROPERTIES RUN_SERIAL TRUE TIMEOUT 300)
    # Durable cluster fixtures start several engines and many I/O threads.
    # Account for their cost in CTest's scheduler.
    set_tests_properties(akkaradb_raft_storage_contract_test akkaradb_raft_snapshot_boundary_test
            akkaradb_stripe_read_consistency_test akkaradb_cluster_transaction_visibility_test
            akkaradb_cluster_transaction_capacity_test akkaradb_cluster_transaction_reservations_test
            akkaradb_cluster_transaction_expired_reservation_test akkaradb_cluster_failure_retention_test
            akkaradb_cluster_nonraft_request_storage_test akkaradb_cluster_transaction_recovery_diagnostics_test
            PROPERTIES TIMEOUT 240)
    # These suites assert timing or concurrency under deliberately blocked work.
    set_tests_properties(akkaradb_cluster_performance_test akkaradb_cluster_partition_query_parallelism_test
            akkaradb_stripe_parallelism_test akkaradb_cluster_placement_options_test
            akkaradb_raft_prevote_test akkaradb_cluster_query_delivery_test akkaradb_stripe_online_placement_test
            akkaradb_cluster_global_queries_test akkaradb_cluster_global_query_conflicts_test
            akkaradb_cluster_transaction_concurrent_capacity_test
            akkaradb_cluster_smoke_test akkaradb_cluster_smoke_tail_test
        PROPERTIES RUN_SERIAL TRUE)
    set_property(TEST akkaradb_cluster_transaction_concurrent_capacity_test PROPERTY TIMEOUT 600)
    set_property(TEST akkaradb_cluster_query_delivery_test PROPERTY TIMEOUT 600)
    set_tests_properties(akkaradb_cluster_partition_query_parallelism_test PROPERTIES TIMEOUT 300 PROCESSORS 4)
    foreach (case IN ITEMS parity-plain parity-secure mirrors-plain mirrors-secure multiple-spares)
        set_tests_properties(akkaradb_cluster_availability_${case}_test PROPERTIES TIMEOUT 360)
    endforeach ()
    get_property(cluster_tests GLOBAL PROPERTY AKKARADB_ISOLATED_CLUSTER_TESTS)
    foreach (test IN LISTS cluster_tests)
        set_property(TEST ${test} PROPERTY PROCESSORS 2)
        get_property(timeout TEST ${test} PROPERTY TIMEOUT)
        if (timeout GREATER_EQUAL 180)
            set_property(TEST ${test} APPEND PROPERTY LABELS ci-long)
            set_property(TEST ${test} PROPERTY PROCESSORS 4)
        endif ()
    endforeach ()
    foreach (case IN ITEMS parity-plain parity-secure mirrors-plain mirrors-secure multiple-spares)
        set_property(TEST akkaradb_cluster_availability_${case}_test PROPERTY PROCESSORS 4)
    endforeach ()
    set_property(TEST akkaradb_cluster_partition_query_parallelism_test PROPERTY PROCESSORS 4)
    set_property(TEST akkaradb_stripe_storage_test PROPERTY PROCESSORS 4)
    set_property(TEST akkaradb_cluster_smoke_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_mirror_recovery_test PROPERTY PROCESSORS 4)
    set_property(TEST akkaradb_cluster_integrity_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_stripe_history_migration_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_stripe_state_recovery_test PROPERTY PROCESSORS 4)
    set_property(TEST akkaradb_cluster_partition_placement_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_partition_bounded_storage_plain_test akkaradb_partition_bounded_storage_secure_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_cluster_partition_raft_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_cluster_transaction_duplicate_finish_test PROPERTY PROCESSORS 4)
    set_property(TEST akkaradb_cluster_transaction_storage_test akkaradb_cluster_transaction_storage_partitioned_test
            akkaradb_cluster_transaction_storage_blobs_test akkaradb_cluster_transaction_storage_seal_test PROPERTY PROCESSORS 6)
    foreach (point IN LISTS recovery_points)
        # Each crash/reopen case owns separate paths and ports. In the
        # pre-decision cases most wall time is the durable transaction lease
        # expiring with no further writes, so allow two recovery cases to
        # overlap within the four-slot CI budget without changing the lease.
        set_property(TEST akkaradb_cluster_transaction_recovery_${point}_test PROPERTY PROCESSORS 2)
    endforeach ()
    set_property(TEST akkaradb_cluster_node_resources_partition_plain_test akkaradb_cluster_node_resources_partition_secure_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_cluster_global_query_delivery_streaming_test akkaradb_cluster_global_query_delivery_partitioned_test
            akkaradb_cluster_global_query_delivery_paired_test akkaradb_cluster_global_query_delivery_secondary_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_cluster_global_query_delivery_secondary_test PROPERTY TIMEOUT 900)
    set_property(TEST akkaradb_cluster_transactions_test akkaradb_cluster_transactions_partitioned_plain_test
            akkaradb_cluster_transactions_partitioned_secure_test PROPERTY PROCESSORS 6)
    foreach (transport IN ITEMS plain secure)
        set_property(TEST akkaradb_cluster_queries_mirror_${transport}_test akkaradb_cluster_queries_partitioned_${transport}_test
                akkaradb_cluster_queries_stripe_${transport}_test akkaradb_cluster_queries_raft_${transport}_test PROPERTY PROCESSORS 4)
    endforeach ()
    set_property(TEST akkaradb_cluster_queries_raft_secure_test akkaradb_cluster_queries_stripe_secure_test PROPERTY PROCESSORS 6)
    set_property(TEST akkaradb_stripe_crash_recovery_test PROPERTY PROCESSORS 4)
    set_property(TEST akkaradb_mirror_fencing_test akkaradb_raft_contract_test akkaradb_cluster_recovery_fencing_test
            akkaradb_raft_sequence_gap_test akkaradb_raft_state_recovery_test akkaradb_cluster_query_resource_test
            PROPERTY PROCESSORS 6)
    # These scenarios spend most of their time waiting for independent
    # replicas or use three-node read fixtures. Keep the full four-slot
    # budget for timing assertions, high-concurrency cases and heavy writers.
    set_property(TEST akkaradb_stripe_state_recovery_test akkaradb_raft_log_retention_test
            akkaradb_cluster_queries_mirror_plain_test akkaradb_cluster_queries_mirror_secure_test
            akkaradb_cluster_queries_partitioned_plain_test akkaradb_cluster_queries_partitioned_secure_test
            akkaradb_cluster_queries_stripe_plain_test akkaradb_cluster_queries_raft_plain_test
            akkaradb_cluster_global_query_mirror_test akkaradb_cluster_global_query_stripe_test
            PROPERTY PROCESSORS 2)
    # These also took a minute or more in the Windows Debug run.
    set_tests_properties(akkaradb_cluster_local_request_test akkaradb_sst_snapshot_visibility_smoke_test
            PROPERTIES TIMEOUT 600)
    set_property(TEST akkaradb_cluster_local_request_test akkaradb_sst_snapshot_visibility_smoke_test
            akkaradb_akkengine_latency_benchmark_smoke APPEND PROPERTY LABELS ci-long)
endif ()

if (AKKARADB_BUILD_TESTS)
    if (WIN32)
        akkaradb_add_isolated_native_test(akkaradb_wal_checkpoint_replace_test akkaradb_engine_recovery_smoke_test --wal-checkpoint-replace)
        set_tests_properties(akkaradb_wal_checkpoint_replace_test PROPERTIES TIMEOUT 15 LABELS "wal;recovery;regression")
    endif ()
    akkaradb_add_isolated_native_test(akkaradb_vlog_wal_recovery_test akkaradb_engine_recovery_smoke_test --vlog-wal-recovery)
    akkaradb_add_isolated_native_test(akkaradb_version_log_wire_compat_test akkaradb_version_log_fault_injection_smoke_test --wire-compat)
    set_tests_properties(akkaradb_version_log_wire_compat_test PROPERTIES TIMEOUT 60 LABELS "vlog;recovery;regression")
    set_tests_properties(akkaradb_vlog_wal_recovery_test PROPERTIES TIMEOUT 60 LABELS "wal;vlog;recovery")
    akkaradb_add_isolated_native_test(akkaradb_blob_sequence_recovery_test akkaradb_engine_recovery_smoke_test --blob-sequence-recovery)
    set_tests_properties(akkaradb_blob_sequence_recovery_test PROPERTIES TIMEOUT 60 LABELS "blob;wal;recovery")
    akkaradb_add_isolated_native_test(akkaradb_sst_close_flush_test akkaradb_engine_recovery_smoke_test --sst-close-flush)
    akkaradb_add_isolated_native_test(akkaradb_sst_promotion_test akkaradb_engine_recovery_smoke_test --sst-promotion)
    akkaradb_add_isolated_native_test(akkaradb_sst_memtable_frontier_test akkaradb_engine_recovery_smoke_test --sst-memtable-frontier)
    set_tests_properties(akkaradb_sst_close_flush_test akkaradb_sst_promotion_test akkaradb_sst_memtable_frontier_test
        PROPERTIES TIMEOUT 120 PROCESSORS 2 LABELS "sst;concurrency;regression")
    set_property(TEST akkaradb_sst_promotion_test APPEND PROPERTY LABELS ci-long)
    set_property(TEST akkaradb_sst_promotion_test PROPERTY TIMEOUT 600)
    # The aggregate recovery and transaction suites take several minutes on
    # Windows and compete for durable I/O with the cluster fixtures.
    set_tests_properties(akkaradb_engine_recovery_smoke_test PROPERTIES
        LABELS "storage;recovery;ci-long" PROCESSORS 4 TIMEOUT 1200)
    set_tests_properties(akkaradb_transaction_smoke_test PROPERTIES
        LABELS "storage;transactions;recovery;ci-long" PROCESSORS 4 TIMEOUT 600)
    set_tests_properties(akkaradb_sst_memtable_safety_smoke_test PROPERTIES
            TIMEOUT 90 PROCESSORS 4 LABELS "sst;memtable;regression")
    set_tests_properties(akkaradb_sst_sequence_order_smoke_test akkaradb_memtable_snapshot_failure_smoke_test
            akkaradb_bptree_insertion_failure_smoke_test
            akkaradb_art_memtable_regression_test
            akkaradb_wormhole_memtable_smoke_test
            akkaradb_skiplist_key_search_smoke_test
        PROPERTIES TIMEOUT 30 LABELS "sst;memtable;regression")
    set_tests_properties(akkaradb_sst_resources_smoke_test PROPERTIES TIMEOUT 90 LABELS "sst;resources;recovery;regression")
endif ()
