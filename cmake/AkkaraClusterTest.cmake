# Network fixtures use fixed logical ports. Give each CTest invocation its own
# 256-port window and a short, private working directory.
function(akkaradb_add_isolated_command name executable)
    add_test(NAME "${name}" COMMAND "${CMAKE_COMMAND}"
            "-DTEST_EXECUTABLE=${executable}" "-DTEST_ARGUMENTS=${ARGN}"
            "-DTEST_NAME=${name}" -P "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/RunIsolatedTest.cmake")
endfunction()

function(akkaradb_add_isolated_native_test name target)
    akkaradb_add_isolated_command("${name}" "$<TARGET_FILE:${target}>" ${ARGN})
endfunction()

function(akkaradb_add_isolated_cluster_test name target)
    get_property(slot GLOBAL PROPERTY AKKARADB_CLUSTER_TEST_SLOT)
    if ("${slot}" STREQUAL "")
        set(slot 0)
    endif ()
    # The runner locks the window and chooses another if a concurrent test
    # already holds it. Reuse preferred windows after exhausting the range.
    math(EXPR base "4096 + (${slot} % 112) * 256")
    math(EXPR next "${slot} + 1")
    set_property(GLOBAL PROPERTY AKKARADB_CLUSTER_TEST_SLOT ${next})
    set_property(GLOBAL APPEND PROPERTY AKKARADB_ISOLATED_CLUSTER_TESTS "${name}")
    add_test(NAME "${name}" COMMAND "${CMAKE_COMMAND}"
            "-DTEST_EXECUTABLE=$<TARGET_FILE:${target}>" "-DTEST_ARGUMENTS=${ARGN}"
            "-DTEST_NAME=${name}" "-DTEST_PORT_BASE=${base}"
            "-DTEST_METRICS_DIR=${CMAKE_BINARY_DIR}/test-wait-metrics"
            -P "${CMAKE_CURRENT_FUNCTION_LIST_DIR}/RunIsolatedTest.cmake")
endfunction()

function(akkaradb_add_cluster_test name)
    akkaradb_add_isolated_cluster_test("${name}" akkaradb_cluster_smoke_test ${ARGN})
endfunction()
