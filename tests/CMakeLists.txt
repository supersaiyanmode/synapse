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
    http_client_test.cc
    http_server_test.cc
    http_pipeline_test.cc
    websocket_test.cc
    websocket_pipeline_test.cc
    udp_test.cc
    rle_test.cc
)

target_compile_features(synapse_tests PRIVATE cxx_std_17)
set_target_properties(synapse_tests PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)

target_link_libraries(synapse_tests
    PRIVATE
        GTest::gtest_main
        synapse_http_client
        synapse_http_server
        synapse_websocket_client
        synapse_udp
        synapse_rle
)

include(GoogleTest)
gtest_discover_tests(synapse_tests)
