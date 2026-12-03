# AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
# Copyright (C) 2026 Swift Storm Studio
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.

# ==================== Build Options ====================
option(AKKARADB_BUILD_SHARED_LIBS "Build AkkaraDB shared libraries (.so/.dll)" ON)
set(BUILD_SHARED_LIBS ${AKKARADB_BUILD_SHARED_LIBS} CACHE BOOL "Build shared libraries (.so/.dll)" FORCE)
if (BUILD_SHARED_LIBS)
    set(AKKARADB_LIBRARY_KIND SHARED)
    set(CMAKE_POSITION_INDEPENDENT_CODE ON CACHE BOOL "Build position-independent code for shared AkkaraDB artifacts" FORCE)
else ()
    set(AKKARADB_LIBRARY_KIND STATIC)
endif ()

option(AKKARADB_BUILD_TESTS "Build unit tests" OFF)
option(AKKARADB_BUILD_JNI "Build JNI bridge for JVM integration" ON)
option(AKKARADB_PACKAGE_JNI_WITH_NATIVE "Package JNI together with the native library artifact" OFF)
option(AKKARADB_BUILD_API_SERVERS "Build API server shared libraries" ON)
option(AKKARADB_BUILD_API_HTTP "Build HTTP API transport backend" ON)
option(AKKARADB_BUILD_API_TCP "Build TCP API transport backend" ON)
option(AKKARADB_BUILD_API_GRPC "Build gRPC API transport backend" ON)
option(AKKARADB_WARNINGS_AS_ERRORS "Treat AkkaraDB compiler warnings as errors" ON)
option(AKKARADB_ENABLE_SANITIZERS "Enable AddressSanitizer and UndefinedBehaviorSanitizer (Clang/GCC)" OFF)

if (NOT IS_ABSOLUTE "${AKKARADB_REVISION_FILE}")
    get_filename_component(AKKARADB_REVISION_FILE "${AKKARADB_REVISION_FILE}" ABSOLUTE BASE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
endif ()

set(AKKARADB_REVISION_FILE "${AKKARADB_REVISION_FILE}" CACHE FILEPATH "AkkaraDB release revision counter file" FORCE)
set(AKKARADB_DETAIL_VERSION_BASE "${AKKARADB_DETAIL_VERSION_BASE}" CACHE STRING "AkkaraDB detailed release version prefix" FORCE)
set(AKKARADB_PRERELEASE "${AKKARADB_PRERELEASE}" CACHE STRING "AkkaraDB prerelease label used in dist artifact names" FORCE)
set(AKKARADB_COMPAT_LINE "${AKKARADB_COMPAT_LINE}" CACHE STRING "AkkaraDB release compatibility line used to match JVM and native artifacts" FORCE)
set(AKKARADB_JNI_ABI "${AKKARADB_JNI_ABI}" CACHE STRING "AkkaraDB JVM/JNI boundary ABI identifier used in JNI artifact metadata" FORCE)
set(AKKARADB_RELEASE_VERSION "${AKKARADB_DETAIL_VERSION_BASE}")
if (NOT AKKARADB_PRERELEASE STREQUAL "")
    set(AKKARADB_RELEASE_VERSION "${AKKARADB_RELEASE_VERSION}-${AKKARADB_PRERELEASE}")
endif ()

if (NOT AKKARADB_BUILD_API_SERVERS)
    set(AKKARADB_BUILD_API_HTTP OFF)
    set(AKKARADB_BUILD_API_TCP OFF)
    set(AKKARADB_BUILD_API_GRPC OFF)
elseif (
    NOT AKKARADB_BUILD_API_HTTP
    AND NOT AKKARADB_BUILD_API_TCP
    AND NOT AKKARADB_BUILD_API_GRPC
)
    message(FATAL_ERROR
            "AKKARADB_BUILD_API_SERVERS=ON requires at least one enabled backend: "
            "AKKARADB_BUILD_API_HTTP, AKKARADB_BUILD_API_TCP, or AKKARADB_BUILD_API_GRPC")
endif ()

# ==================== C++ Standard ====================
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# ==================== Directory Configuration ====================
set(AKKARA_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/akkara)
set(AKKARADB_DIR ${AKKARA_ROOT}/akkaradb)
set(AKKENGINE_DIR ${AKKARA_ROOT}/akkengine)
set(AKKSERVER_DIR ${AKKARA_ROOT}/akkserver)

set(AKKARADB_INCLUDE_DIR ${AKKARADB_DIR}/include)
set(AKKARADB_SRC_DIR ${AKKARADB_DIR}/src)

set(AKKENGINE_INCLUDE_DIR ${AKKENGINE_DIR}/include)
set(AKKENGINE_SRC_DIR ${AKKENGINE_DIR}/src)

set(AKKSERVER_INCLUDE_DIR ${AKKSERVER_DIR}/include)
set(AKKSERVER_SRC_DIR ${AKKSERVER_DIR}/src)
set(AKKSERVER_PROTO_DIR ${AKKSERVER_DIR}/proto)

set(AKKARADB_RUNTIME_OUTPUT_DIR "${CMAKE_BINARY_DIR}/bin")
set(AKKARADB_TEST_OUTPUT_DIR "${CMAKE_BINARY_DIR}/test")
file(MAKE_DIRECTORY "${AKKARADB_RUNTIME_OUTPUT_DIR}")

string(TOLOWER "${CMAKE_SYSTEM_NAME}" AKKARADB_DIST_OS)
if (AKKARADB_DIST_OS STREQUAL "darwin")
    set(AKKARADB_DIST_OS "macos")
endif ()

string(TOLOWER "${CMAKE_SYSTEM_PROCESSOR}" AKKARADB_DIST_ARCH)
if (AKKARADB_DIST_ARCH MATCHES "^(amd64|x86_64)$")
    set(AKKARADB_DIST_ARCH "x86_64")
elseif (AKKARADB_DIST_ARCH MATCHES "^(arm64|aarch64)$")
    set(AKKARADB_DIST_ARCH "aarch64")
endif ()

set(AKKARADB_DIST_PLATFORM "${AKKARADB_DIST_OS}-${AKKARADB_DIST_ARCH}")
set(AKKARADB_NATIVE_OUTPUT_NAME "akkaradb-native-${AKKARADB_RELEASE_VERSION}")
set(AKKARADB_API_OUTPUT_NAME "akkaradb-api-${AKKARADB_RELEASE_VERSION}")
set(AKKARADB_API_HTTP_OUTPUT_NAME "akkaradb-api-http-${AKKARADB_RELEASE_VERSION}")
set(AKKARADB_API_TCP_OUTPUT_NAME "akkaradb-api-tcp-${AKKARADB_RELEASE_VERSION}")
set(AKKARADB_API_GRPC_OUTPUT_NAME "akkaradb-api-grpc-${AKKARADB_RELEASE_VERSION}")
set(AKKARADB_CLUSTER_OUTPUT_NAME "akkaradb-cluster-${AKKARADB_RELEASE_VERSION}")
string(REGEX MATCH "^[0-9]+" AKKARADB_NATIVE_GENERATION "${AKKARADB_COMPAT_LINE}")
set(AKKARADB_JNI_METADATA "jni.${AKKARADB_JNI_ABI}")
set(AKKARADB_JNI_OUTPUT_NAME "akkaradb-jni-${AKKARADB_RELEASE_VERSION}+${AKKARADB_JNI_METADATA}")

if (WIN32)
    set(AKKARADB_NATIVE_DIST_LIBRARY_NAME "akkaradb-native-${AKKARADB_RELEASE_VERSION}.dll")
    set(AKKARADB_API_DIST_LIBRARY_NAME "akkaradb-api-${AKKARADB_RELEASE_VERSION}.dll")
    set(AKKARADB_API_HTTP_DIST_LIBRARY_NAME "akkaradb-api-http-${AKKARADB_RELEASE_VERSION}.dll")
    set(AKKARADB_API_TCP_DIST_LIBRARY_NAME "akkaradb-api-tcp-${AKKARADB_RELEASE_VERSION}.dll")
    set(AKKARADB_API_GRPC_DIST_LIBRARY_NAME "akkaradb-api-grpc-${AKKARADB_RELEASE_VERSION}.dll")
    set(AKKARADB_CLUSTER_DIST_LIBRARY_NAME "akkaradb-cluster-${AKKARADB_RELEASE_VERSION}.dll")
    set(AKKARADB_JNI_DIST_LIBRARY_NAME "akkaradb-jni-${AKKARADB_RELEASE_VERSION}+${AKKARADB_JNI_METADATA}.dll")
elseif (APPLE)
    set(AKKARADB_NATIVE_DIST_LIBRARY_NAME "libakkaradb-native-${AKKARADB_RELEASE_VERSION}.dylib")
    set(AKKARADB_API_DIST_LIBRARY_NAME "libakkaradb-api-${AKKARADB_RELEASE_VERSION}.dylib")
    set(AKKARADB_API_HTTP_DIST_LIBRARY_NAME "libakkaradb-api-http-${AKKARADB_RELEASE_VERSION}.dylib")
    set(AKKARADB_API_TCP_DIST_LIBRARY_NAME "libakkaradb-api-tcp-${AKKARADB_RELEASE_VERSION}.dylib")
    set(AKKARADB_API_GRPC_DIST_LIBRARY_NAME "libakkaradb-api-grpc-${AKKARADB_RELEASE_VERSION}.dylib")
    set(AKKARADB_CLUSTER_DIST_LIBRARY_NAME "libakkaradb-cluster-${AKKARADB_RELEASE_VERSION}.dylib")
    set(AKKARADB_JNI_DIST_LIBRARY_NAME "libakkaradb-jni-${AKKARADB_RELEASE_VERSION}+${AKKARADB_JNI_METADATA}.dylib")
else ()
    set(AKKARADB_NATIVE_DIST_LIBRARY_NAME "akkaradb-native-${AKKARADB_RELEASE_VERSION}.so")
    set(AKKARADB_API_DIST_LIBRARY_NAME "akkaradb-api-${AKKARADB_RELEASE_VERSION}.so")
    set(AKKARADB_API_HTTP_DIST_LIBRARY_NAME "akkaradb-api-http-${AKKARADB_RELEASE_VERSION}.so")
    set(AKKARADB_API_TCP_DIST_LIBRARY_NAME "akkaradb-api-tcp-${AKKARADB_RELEASE_VERSION}.so")
    set(AKKARADB_API_GRPC_DIST_LIBRARY_NAME "akkaradb-api-grpc-${AKKARADB_RELEASE_VERSION}.so")
    set(AKKARADB_CLUSTER_DIST_LIBRARY_NAME "akkaradb-cluster-${AKKARADB_RELEASE_VERSION}.so")
    set(AKKARADB_JNI_DIST_LIBRARY_NAME "akkaradb-jni-${AKKARADB_RELEASE_VERSION}+${AKKARADB_JNI_METADATA}.so")
endif ()

set(AKKARADB_NATIVE_DIST_DIR "${CMAKE_CURRENT_SOURCE_DIR}/dist/native/${AKKARADB_RELEASE_VERSION}")
set(AKKARADB_JNI_DIST_DIR "${CMAKE_CURRENT_SOURCE_DIR}/dist/jni/${AKKARADB_RELEASE_VERSION}")
set(AKKARADB_NATIVE_PACKAGE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/dist/native")
set(AKKARADB_RELEASE_DIST_DIR "${AKKARADB_NATIVE_DIST_DIR}")
set(AKKARADB_SDK_PACKAGE_NAME "akkaradb-sdk-${AKKARADB_RELEASE_VERSION}-${AKKARADB_DIST_PLATFORM}")
set(AKKARADB_SDK_EXTRACT_DIR "${CMAKE_BINARY_DIR}/sdk-package/${AKKARADB_SDK_PACKAGE_NAME}")
set(AKKARADB_SDK_ZIP "${AKKARADB_RELEASE_DIST_DIR}/${AKKARADB_SDK_PACKAGE_NAME}.zip")
file(MAKE_DIRECTORY "${AKKARADB_NATIVE_DIST_DIR}")
file(MAKE_DIRECTORY "${AKKARADB_JNI_DIST_DIR}")
file(MAKE_DIRECTORY "${AKKARADB_RELEASE_DIST_DIR}")

# ==================== Compiler Settings ====================
if (MSVC)
    add_compile_options(/W4 /permissive- /utf-8)
    add_compile_definitions(_CRT_SECURE_NO_WARNINGS)
    if (AKKARADB_BUILD_JNI)
        set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>DLL" CACHE STRING "" FORCE)
    endif ()
else ()
    add_compile_options(-Wall -Wextra -pedantic)
endif ()

if (CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Wno-c++26-extensions>)
endif ()

if (AKKARADB_ENABLE_SANITIZERS)
    if (MSVC OR NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
        message(FATAL_ERROR "AKKARADB_ENABLE_SANITIZERS requires non-MSVC Clang or GCC")
    endif ()
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=all)
    add_link_options(-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=all)
endif ()

# ==================== Windows-specific definitions ====================
if (WIN32)
    add_compile_definitions(NOMINMAX WIN32_LEAN_AND_MEAN)
endif ()
