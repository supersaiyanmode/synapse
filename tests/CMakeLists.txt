include(FetchContent)
FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://github.com/google/googletest.git
  GIT_TAG v1.14.0
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

add_executable(synapse_tests
    test_main.cpp
    http_server_test.cc
    http_client_test.cc
    websocket_test.cc
)

target_link_libraries(synapse_tests
    GTest::gtest_main
    synapse
)

include(GoogleTest)
gtest_discover_tests(synapse_tests)
