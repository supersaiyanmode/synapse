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
    pipeline/test_basic_pipeline.cc
    pipeline/test_context_in_pipeline.cc
    pipeline/test_pipeline_routing.cc
    pipeline/test_http_pipeline_routing.cc
    pipeline/test_rle_pipeline.cc
    pipeline/test_pipeline_lifecycle.cc
    http/test_http_basic.cc
    http/test_http_pipeline.cc
    websocket/test_websocket_basic.cc
    websocket/test_websocket_pipeline.cc
    websocket/test_websocket_close.cc
    udp/test_udp_basic.cc
)

target_compile_features(synapse_tests PRIVATE cxx_std_17)
set_target_properties(synapse_tests PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)

target_link_libraries(synapse_tests
    PRIVATE
        GTest::gtest_main
        synapse_client
        synapse_http_client
        synapse_http_server
        synapse_websocket_client
        synapse_udp
        synapse_rle
)

include(GoogleTest)
gtest_discover_tests(synapse_tests)
