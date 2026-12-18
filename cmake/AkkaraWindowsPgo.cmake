option(AKKARADB_ENABLE_WINDOWS_PGO "Use ThinLTO and automatic PGO for Windows x64 Release DLL builds" ON)

string(TOUPPER "${CMAKE_BUILD_TYPE}" AKKARADB_PGO_CONFIGURATION)
if(NOT (WIN32 AND BUILD_SHARED_LIBS AND AKKARADB_DIST_ARCH STREQUAL "x86_64"
        AND AKKARADB_PGO_CONFIGURATION STREQUAL "RELEASE"
        AND CMAKE_GENERATOR MATCHES "^(Ninja|NMake Makefiles)$"
        AND NOT CMAKE_CROSSCOMPILING AND (AKKARADB_ENABLE_WINDOWS_PGO OR AKKARADB_PGO_TRAINING_BUILD)))
    return()
endif()

set(pgo_targets akkaradb akkaradb_akkengine_latency_benchmark akkaradb_aot_query_benchmark)
foreach (target IN LISTS pgo_targets)
    set_property(TARGET ${target} PROPERTY LINKER_TYPE LLD)
    target_compile_options(${target} PRIVATE /O2 /clang:-flto=thin)
endforeach ()

if(AKKARADB_PGO_TRAINING_BUILD)
    execute_process(COMMAND "${CMAKE_CXX_COMPILER}" /clang:--print-resource-dir
            OUTPUT_VARIABLE resource_dir OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
    set(profile_runtime "${resource_dir}/lib/windows/clang_rt.profile-x86_64.lib")
    if(NOT EXISTS "${profile_runtime}")
        message(FATAL_ERROR "Windows PGO requires the LLVM profile runtime at ${profile_runtime}")
    endif()
    foreach (target IN LISTS pgo_targets)
        target_compile_options(${target} PRIVATE /clang:-fprofile-instr-generate)
        target_link_options(${target} PRIVATE /INCLUDE:__llvm_profile_runtime)
        target_link_libraries(${target} PRIVATE "${profile_runtime}")
    endforeach ()
    return()
endif()

get_filename_component(llvm_bin "${CMAKE_CXX_COMPILER}" DIRECTORY)
find_program(AKKARADB_LLVM_PROFDATA NAMES llvm-profdata HINTS "${llvm_bin}" REQUIRED)
set(pgo_dir "${CMAKE_CURRENT_BINARY_DIR}/pgo")
set(pgo_profile "${pgo_dir}/akkaradb.profdata")
set(pgo_stamp "${pgo_dir}/training-complete")
# IDEs may query clang-cl's built-in macros before any build target runs.
# Give clang a valid empty profile until the training target replaces it.
if(NOT EXISTS "${pgo_profile}")
    file(MAKE_DIRECTORY "${pgo_dir}")
    file(WRITE "${pgo_dir}/empty-profile.txt" "akkaradb_empty_profile\n0\n1\n0\n")
    execute_process(COMMAND "${AKKARADB_LLVM_PROFDATA}" merge --instr "${pgo_dir}/empty-profile.txt" -o "${pgo_profile}"
            COMMAND_ERROR_IS_FATAL ANY)
    file(REMOVE "${pgo_stamp}")
endif()
set(training_flags
        "-DCMAKE_C_FLAGS=${CMAKE_C_FLAGS}" "-DCMAKE_C_FLAGS_RELEASE=${CMAKE_C_FLAGS_RELEASE}"
        "-DCMAKE_CXX_FLAGS=${CMAKE_CXX_FLAGS}" "-DCMAKE_CXX_FLAGS_RELEASE=${CMAKE_CXX_FLAGS_RELEASE}")
if(DEFINED CMAKE_MSVC_RUNTIME_LIBRARY)
    list(APPEND training_flags "-DCMAKE_MSVC_RUNTIME_LIBRARY=${CMAKE_MSVC_RUNTIME_LIBRARY}")
endif()
foreach (openssl_option IN ITEMS CMAKE_TOOLCHAIN_FILE VCPKG_TARGET_TRIPLET OPENSSL_ROOT_DIR OPENSSL_USE_STATIC_LIBS
        OPENSSL_MSVC_STATIC_RT OPENSSL_INCLUDE_DIR LIB_EAY_DEBUG LIB_EAY_RELEASE SSL_EAY_DEBUG SSL_EAY_RELEASE
        AKKARADB_FETCH_OPENSSL)
    if(DEFINED ${openssl_option})
        list(APPEND training_flags "-D${openssl_option}=${${openssl_option}}")
    endif()
endforeach ()
# NMake does not invalidate custom outputs when only the recipe arguments change.
file(GENERATE OUTPUT "${pgo_dir}/training-settings.txt" CONTENT "${training_flags}\n")

file(GLOB_RECURSE pgo_inputs CONFIGURE_DEPENDS
        "${AKKARADB_DIR}/*.h" "${AKKARADB_DIR}/*.hpp" "${AKKARADB_DIR}/*.inc" "${AKKARADB_DIR}/*.cpp"
        "${AKKENGINE_DIR}/*.h" "${AKKENGINE_DIR}/*.hpp" "${AKKENGINE_DIR}/*.inc" "${AKKENGINE_DIR}/*.cpp"
        "${AKKSERVER_DIR}/*.h" "${AKKSERVER_DIR}/*.hpp" "${AKKSERVER_DIR}/*.inc" "${AKKSERVER_DIR}/*.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/*.h" "${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/*.hpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/*.cmake")

get_target_property(kv_source akkaradb_akkengine_latency_benchmark SOURCES)
get_target_property(query_source akkaradb_aot_query_benchmark SOURCES)
add_custom_command(OUTPUT "${pgo_stamp}" BYPRODUCTS "${pgo_profile}"
        COMMAND "${CMAKE_COMMAND}" -S "${CMAKE_CURRENT_SOURCE_DIR}" -B "${pgo_dir}/train" -G "${CMAKE_GENERATOR}"
        "-DCMAKE_MAKE_PROGRAM=${CMAKE_MAKE_PROGRAM}"
        "-DCMAKE_C_COMPILER=${CMAKE_C_COMPILER}" "-DCMAKE_CXX_COMPILER=${CMAKE_CXX_COMPILER}"
        ${training_flags}
        "-DAKKARADB_VERSION_PROPERTIES_FILE=${AKKARADB_VERSION_PROPERTIES_FILE}"
        "-DAKKARADB_WARNINGS_AS_ERRORS=${AKKARADB_WARNINGS_AS_ERRORS}"
        -DCMAKE_BUILD_TYPE=Release -DAKKARADB_PGO_TRAINING_BUILD=ON
        -DAKKARADB_BUILD_SHARED_LIBS=ON -DAKKARADB_BUILD_JNI=OFF -DAKKARADB_BUILD_API_SERVERS=OFF
        "-DFETCHCONTENT_SOURCE_DIR_ZSTD=${zstd_SOURCE_DIR}"
        "-DFETCHCONTENT_SOURCE_DIR_BOOST_PFR=${boost_pfr_SOURCE_DIR}"
        "-DFETCHCONTENT_SOURCE_DIR_MONOCYPHER=${monocypher_SOURCE_DIR}"
        "-DFETCHCONTENT_SOURCE_DIR_MBEDTLS=${mbedtls_SOURCE_DIR}"
        COMMAND "${CMAKE_COMMAND}" --build "${pgo_dir}/train"
        --target akkaradb_akkengine_latency_benchmark akkaradb_aot_query_benchmark
        COMMAND "${CMAKE_COMMAND}" "-DPGO_DIR=${pgo_dir}" "-DLLVM_PROFDATA=${AKKARADB_LLVM_PROFDATA}"
        -P "${CMAKE_CURRENT_LIST_DIR}/TrainWindowsPgo.cmake"
        COMMAND "${CMAKE_COMMAND}" -E touch "${pgo_stamp}"
        DEPENDS ${pgo_inputs} "${kv_source}" "${query_source}" "${CMAKE_CURRENT_SOURCE_DIR}/CMakeLists.txt"
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/settings/CMakeLists.txt" "${pgo_dir}/training-settings.txt"
        "${AKKARADB_VERSION_PROPERTIES_FILE}" "${CMAKE_CXX_COMPILER}" "${AKKARADB_LLVM_PROFDATA}"
        COMMENT "Training the Windows Release AkkaraDB PGO profile"
        USES_TERMINAL VERBATIM)
add_custom_target(akkaradb_pgo_profile DEPENDS "${pgo_stamp}")

foreach (target IN LISTS pgo_targets)
    add_dependencies(${target} akkaradb_pgo_profile)
    target_compile_options(${target} PRIVATE "/clang:-fprofile-instr-use=${pgo_profile}"
            /clang:-Wno-profile-instr-unprofiled)
    get_target_property(sources ${target} SOURCES)
    set_property(SOURCE ${sources} APPEND PROPERTY OBJECT_DEPENDS "${pgo_stamp}")
endforeach ()
message(STATUS "AkkaraDB: Windows Release DLL uses /O2, ThinLTO, and automatic PGO")
