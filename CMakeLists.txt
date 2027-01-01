cmake_minimum_required(VERSION 3.11)
project(shm_pubsub VERSION 0.4.0 LANGUAGES C CXX)

if(CMAKE_VERSION VERSION_LESS 3.21)
  if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    set(PROJECT_IS_TOP_LEVEL ON)
  else()
    set(PROJECT_IS_TOP_LEVEL OFF)
  endif()
endif()

option(SHM_PUBSUB_BUILD_TESTS "Build shm_pubsub tests" ${PROJECT_IS_TOP_LEVEL})
option(SHM_PUBSUB_BUILD_EXAMPLES "Build shm_pubsub examples" ${PROJECT_IS_TOP_LEVEL})
option(SHM_PUBSUB_BUILD_TOOLS "Build the shmtop inspector" ${PROJECT_IS_TOP_LEVEL})
option(SHM_PUBSUB_BUILD_BENCHMARKS "Build reproducible benchmarks" OFF)
option(SHM_PUBSUB_BUILD_C "Build the C API shared library" ${PROJECT_IS_TOP_LEVEL})
option(SHM_PUBSUB_INSTALL "Generate the install target" ${PROJECT_IS_TOP_LEVEL})

include(GNUInstallDirs)
find_package(Threads REQUIRED)

add_library(shm_pubsub INTERFACE)
add_library(shm_pubsub::shm_pubsub ALIAS shm_pubsub)
target_include_directories(shm_pubsub INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_compile_features(shm_pubsub INTERFACE cxx_std_11)
target_link_libraries(shm_pubsub INTERFACE Threads::Threads rt)

function(shm_pubsub_internal_target target)
  set_target_properties(${target} PROPERTIES CXX_STANDARD 11 CXX_STANDARD_REQUIRED ON
                                             CXX_EXTENSIONS OFF)
  target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic -Wshadow)
  target_link_libraries(${target} PRIVATE shm_pubsub)
endfunction()

if(SHM_PUBSUB_BUILD_EXAMPLES)
  foreach(example publisher subscriber broadcast work_queue wait_set)
    add_executable(${example}_example examples/${example}.cpp)
    shm_pubsub_internal_target(${example}_example)
  endforeach()
endif()

if(SHM_PUBSUB_BUILD_TOOLS)
  add_executable(shmtop tools/shmtop.cpp)
  shm_pubsub_internal_target(shmtop)
endif()

if(SHM_PUBSUB_BUILD_TESTS)
  enable_testing()
  set(SHM_PUBSUB_TESTS free_list_test mpmc_queue_test semantics_test multiprocess_test
                       fairness_test wakeup_test crash_leak_test crash_matrix_test stress_test
                       wait_set_test header_collision_test membership_test
                       slot_contention_test local_repair_test work_queue_test
                       chaos_test typed_test io_uring_test group_epoch_test
                       delivery_regression_test takeover_test pending_once_test
                       pending_shared_block_test)
  foreach(test ${SHM_PUBSUB_TESTS})
    add_executable(${test} tests/${test}.cpp)
    shm_pubsub_internal_target(${test})
    add_test(NAME ${test} COMMAND ${test})
    set_tests_properties(${test} PROPERTIES TIMEOUT 60)
  endforeach()
  target_compile_definitions(crash_matrix_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  target_compile_definitions(local_repair_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  target_compile_definitions(work_queue_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  target_compile_definitions(group_epoch_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  target_compile_definitions(delivery_regression_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  target_compile_definitions(takeover_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  target_compile_definitions(pending_once_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  target_compile_definitions(pending_shared_block_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  add_test(NAME pending_row_reuse_test COMMAND pending_once_test --case cross_generation_row_reuse)
  set_tests_properties(pending_row_reuse_test PROPERTIES TIMEOUT 60)
  add_test(NAME pending_p1_takeover_room_test
           COMMAND pending_once_test --case takeover_after_match_with_room)
  add_test(NAME pending_p1_takeover_full_test
           COMMAND pending_once_test --case takeover_after_match_queue_full)
  set_tests_properties(pending_p1_takeover_room_test pending_p1_takeover_full_test
                       PROPERTIES TIMEOUT 60)
  add_test(NAME pending_p0_4_collect_leak_test
           COMMAND pending_once_test --case collect_alone_reclaims_cell_clear_crash)
  add_test(NAME pending_p0_4_live_finish_test
           COMMAND pending_once_test --case recover_during_live_finish)
  set_tests_properties(pending_p0_4_collect_leak_test pending_p0_4_live_finish_test
                       PROPERTIES TIMEOUT 60)
  # When a recovery is complete: who is still flushing, which repairs took
  # effect, and which requests it answered.
  foreach(case park_crash_then_room
               parked_claim_order_converges
               parked_claim_order_converges_live
               park_claimed_counts_zero_acct_claim
               park_claimed_counts_zero_acct_cell
               park_claimed_counts_zero_recount_claim
               park_claimed_counts_zero_recount_cell
               damage_resolve_queues_corrupted
               damage_repair_before_commit
               queued_then_full_wakes
               reclaim_pin_timeout_wakes
               wake_reclaim_after_tombstone
               wake_recovery_compensates
               recover_keeps_live_take_flush
               recover_keeps_live_collect_flush
               collect_alone_after_dead_take_flush
               collect_alone_after_dead_collect_flush
               collect_alone_after_dead_recover_flush
               live_collect_flush_keeps_its_cell
               recover_repairs_after_lost_cas
               recover_reports_unfinished_repair
               request_during_recovery_survives
               collect_alone_after_dead_recovery
               recover_reports_referenced_free_block
               collect_reclaims_dead_publisher_during_live_flush
               recount_skips_flush_started_after_gate
               recover_reports_unreadable_queue_positions
               nondurable_commit_hole_after_commit
               nondurable_commit_hole_after_enqueue
               committed_consumed_repair
               same_queue_two_copies
               repair_restores_mark_wakes
               full_rollback_wakes
               recount_during_commit_hole_take
               recount_during_commit_hole_collect
               park_crash_after_arm
               park_crash_before_discard
               park_crash_after_resume_parks)
    add_test(NAME recovery_${case} COMMAND pending_once_test --case ${case})
    set_tests_properties(recovery_${case} PROPERTIES TIMEOUT 60)
  endforeach()
  # The path taken with UAPI headers older than Linux 6.7, on any build host.
  add_executable(io_uring_off_test tests/io_uring_test.cpp)
  shm_pubsub_internal_target(io_uring_off_test)
  target_compile_definitions(io_uring_off_test PRIVATE SHM_PUBSUB_HAS_IO_URING_FUTEX=0)
  add_test(NAME io_uring_off_test COMMAND io_uring_off_test)
  # Uses only single_include/, not the shm_pubsub target's include/.
  add_executable(single_include_test tests/single_include_test.cpp)
  set_target_properties(single_include_test PROPERTIES CXX_STANDARD 11 CXX_STANDARD_REQUIRED ON
                                                       CXX_EXTENSIONS OFF)
  target_compile_options(single_include_test PRIVATE -Wall -Wextra -Wpedantic -Wshadow)
  target_include_directories(single_include_test PRIVATE
                             ${CMAKE_CURRENT_SOURCE_DIR}/single_include)
  target_link_libraries(single_include_test PRIVATE Threads::Threads rt)
  add_test(NAME single_include_test COMMAND single_include_test)
  set_tests_properties(io_uring_off_test single_include_test PROPERTIES TIMEOUT 60)
  # Counts context switches, so CPU contention from parallel tests skews it.
  set_tests_properties(wakeup_test PROPERTIES RUN_SERIAL TRUE)
  set_tests_properties(group_epoch_test PROPERTIES TIMEOUT 120)
  set_tests_properties(chaos_test PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE LABELS "chaos")
  foreach(mode poll wait)
    add_test(NAME chaos_mixed_${mode} COMMAND chaos_test 3 all ${mode} gc 20261214)
    set_tests_properties(chaos_mixed_${mode} PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE LABELS "chaos")
  endforeach()
  # Deterministic positive and negative tests of the stress test's own ledger,
  # verifier, command line and wait helper.
  add_executable(mpmc_crash_stress_unit_test tests/mpmc_crash_stress_unit_test.cpp)
  shm_pubsub_internal_target(mpmc_crash_stress_unit_test)
  add_test(NAME mpmc_crash_stress_unit_test COMMAND mpmc_crash_stress_unit_test)
  set_tests_properties(mpmc_crash_stress_unit_test PROPERTIES TIMEOUT 60)
  # MPMC continuous-fault stress (PR-0.8): 26 or 34 child processes plus the
  # parent, so it runs alone. In CI mode it ends on coverage (about 1.5 s, at
  # most 45 s, or 120 s under a sanitizer).
  add_executable(mpmc_crash_stress_test tests/mpmc_crash_stress_test.cpp)
  shm_pubsub_internal_target(mpmc_crash_stress_test)
  target_compile_definitions(mpmc_crash_stress_test PRIVATE SHM_PUBSUB_FAULT_INJECTION)
  add_test(NAME mpmc_crash_stress_test COMMAND mpmc_crash_stress_test)
  # A budget too small for one epoch per configuration must be an error (exit
  # status 1), not a success without any epoch.
  add_test(NAME mpmc_crash_stress_zero_epoch_rejected
           COMMAND sh -c "\"$1\" --seconds 1 --config all; test $? -eq 1" sh
                   $<TARGET_FILE:mpmc_crash_stress_test>)
  # --require-all-kill-points must not certify an explicit subset of the points.
  add_test(NAME mpmc_crash_stress_partial_points_rejected
           COMMAND sh -c "for mode in --ci '--seconds 10'; do \"$1\" $mode --require-all-kill-points --kill-points take.after_claim; test $? -eq 1 || exit 1; done" sh
                   $<TARGET_FILE:mpmc_crash_stress_test>)
  set_tests_properties(mpmc_crash_stress_zero_epoch_rejected
                       mpmc_crash_stress_partial_points_rejected PROPERTIES TIMEOUT 30)
  if(CMAKE_CXX_FLAGS MATCHES "-fsanitize=")
    set_tests_properties(mpmc_crash_stress_test PROPERTIES TIMEOUT 150 RUN_SERIAL TRUE LABELS "chaos")
  else()
    set_tests_properties(mpmc_crash_stress_test PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE LABELS "chaos")
  endif()
  # Opt in to longer runs without extending the normal CTest suite.
  set(SHM_PUBSUB_SOAK_SECONDS 600 CACHE STRING "Seconds per mixed restart mode")
  set(SHM_PUBSUB_SOAK_SEED 20261214 CACHE STRING "Seed for the mixed restart sequence")
  add_custom_target(chaos_soak
    COMMAND chaos_test ${SHM_PUBSUB_SOAK_SECONDS} all poll gc ${SHM_PUBSUB_SOAK_SEED}
    COMMAND chaos_test ${SHM_PUBSUB_SOAK_SECONDS} all wait gc ${SHM_PUBSUB_SOAK_SEED}
    DEPENDS chaos_test USES_TERMINAL VERBATIM)
  find_program(SHM_PUBSUB_PYTHON3 python3)
  if(SHM_PUBSUB_PYTHON3)
    add_test(NAME compare_commits_test
             COMMAND ${SHM_PUBSUB_PYTHON3} ${CMAKE_CURRENT_SOURCE_DIR}/tests/compare_commits_test.py)
    set_tests_properties(compare_commits_test PROPERTIES TIMEOUT 120)
  endif()
endif()

if(SHM_PUBSUB_BUILD_BENCHMARKS)
  foreach(bench latency_benchmark throughput_benchmark control_path_benchmark
              empty_take_benchmark collect_idle_benchmark)
    add_executable(${bench} benchmarks/${bench}.cpp)
    shm_pubsub_internal_target(${bench})
  endforeach()
  add_executable(uds_benchmark benchmarks/uds_benchmark.cpp)
  set_target_properties(uds_benchmark PROPERTIES CXX_STANDARD 11)
  target_link_libraries(uds_benchmark PRIVATE Threads::Threads)
endif()

if(SHM_PUBSUB_BUILD_C)
  add_library(shm_pubsub_c SHARED bindings/c/shm_pubsub.cpp)
  set_target_properties(shm_pubsub_c PROPERTIES CXX_STANDARD 11 CXX_STANDARD_REQUIRED ON
                                                CXX_EXTENSIONS OFF OUTPUT_NAME shm_pubsub_c)
  target_compile_options(shm_pubsub_c PRIVATE -Wall -Wextra -Wpedantic -Wshadow)
  target_link_libraries(shm_pubsub_c PUBLIC shm_pubsub)
  target_include_directories(shm_pubsub_c PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/bindings/c>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
  if(SHM_PUBSUB_BUILD_TESTS)
    add_executable(c_api_test bindings/c/test_c.c)
    target_link_libraries(c_api_test PRIVATE shm_pubsub_c Threads::Threads)
    # CI passes sanitizers only through CMAKE_CXX_FLAGS, so the C++ library is
    # instrumented and this C executable is not. ASan then aborts at startup
    # because its runtime is not first in the initial library list. Repeat the
    # -fsanitize= link flags on the executable.
    if(CMAKE_CXX_FLAGS MATCHES "-fsanitize=")
      string(REGEX MATCHALL "-fsanitize=[^ ]+" shm_pubsub_sanitizers "${CMAKE_CXX_FLAGS}")
      target_link_options(c_api_test PRIVATE ${shm_pubsub_sanitizers})
    endif()
    add_test(NAME c_api_test COMMAND c_api_test)
  endif()
  if(SHM_PUBSUB_INSTALL)
    install(TARGETS shm_pubsub_c EXPORT shm_pubsubTargets)
    install(FILES bindings/c/shm_pubsub.h DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  endif()
endif()

if(SHM_PUBSUB_INSTALL)
  include(CMakePackageConfigHelpers)
  set(SHM_PUBSUB_CMAKE_DIR ${CMAKE_INSTALL_LIBDIR}/cmake/shm_pubsub)
  install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(TARGETS shm_pubsub EXPORT shm_pubsubTargets)
  install(EXPORT shm_pubsubTargets NAMESPACE shm_pubsub:: DESTINATION ${SHM_PUBSUB_CMAKE_DIR})
  configure_package_config_file(cmake/shm_pubsubConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/shm_pubsubConfig.cmake INSTALL_DESTINATION ${SHM_PUBSUB_CMAKE_DIR})
  set(SHM_PUBSUB_ARCH_INDEPENDENT)
  if(NOT CMAKE_VERSION VERSION_LESS 3.14)
    set(SHM_PUBSUB_ARCH_INDEPENDENT ARCH_INDEPENDENT)
  endif()
  # 0.x releases change the shared-memory layout between minor versions.
  write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/shm_pubsubConfigVersion.cmake
    COMPATIBILITY SameMinorVersion ${SHM_PUBSUB_ARCH_INDEPENDENT})
  install(FILES ${CMAKE_CURRENT_BINARY_DIR}/shm_pubsubConfig.cmake
                ${CMAKE_CURRENT_BINARY_DIR}/shm_pubsubConfigVersion.cmake
          DESTINATION ${SHM_PUBSUB_CMAKE_DIR})
  install(FILES LICENSE NOTICE DESTINATION ${CMAKE_INSTALL_DATADIR}/doc/shm_pubsub)
endif()
