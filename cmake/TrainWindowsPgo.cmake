set(raw_dir "${PGO_DIR}/profiles")
file(MAKE_DIRECTORY "${raw_dir}")
file(GLOB raw_profiles "${raw_dir}/*.profraw")
if(raw_profiles)
    file(REMOVE ${raw_profiles})
endif()

# %m keeps the DLL and executable profiles distinct, and %p separates runs.
set(ENV{LLVM_PROFILE_FILE} "${raw_dir}/%m-%p.profraw")
set(bin_dir "${PGO_DIR}/train/bin")

function(train_workload iterations keys value_bytes scan_rows query_rows query_samples query_threshold)
    execute_process(COMMAND "${bin_dir}/akkaradb_akkengine_latency_benchmark.exe"
            --sst f --vlog f --wal f --backend art --warmup 2000
            --iterations "${iterations}" --keys "${keys}" --value-bytes "${value_bytes}" --scan-rows "${scan_rows}"
            --csv-dir "${PGO_DIR}/training-results"
            COMMAND_ERROR_IS_FATAL ANY)
    set(query_log "${PGO_DIR}/query-training-${query_rows}")
    execute_process(COMMAND "${bin_dir}/akkaradb_aot_query_benchmark.exe"
            "${query_rows}" "${query_samples}" "${value_bytes}" "${query_threshold}"
            OUTPUT_FILE "${query_log}.csv" ERROR_FILE "${query_log}.log"
            RESULT_VARIABLE query_result)
    if(NOT query_result EQUAL 0)
        message(FATAL_ERROR "Query PGO training failed (${query_result}). See ${query_log}.log")
    endif()
endfunction()

train_workload(12000 16000 64 16 4000 17 72)
train_workload(26000 22000 128 64 7000 19 31)

file(GLOB raw_profiles "${raw_dir}/*.profraw")
list(LENGTH raw_profiles profile_count)
if(profile_count LESS 8)
    message(FATAL_ERROR "Expected separate PGO profiles from both benchmarks and the DLL in ${raw_dir}")
endif()
execute_process(COMMAND "${LLVM_PROFDATA}" merge ${raw_profiles} -o "${PGO_DIR}/akkaradb.profdata.tmp"
        COMMAND_ERROR_IS_FATAL ANY)
file(RENAME "${PGO_DIR}/akkaradb.profdata.tmp" "${PGO_DIR}/akkaradb.profdata")
