cmake_minimum_required(VERSION 3.15)
project(synapse VERSION 0.1.0 LANGUAGES CXX)

option(SYNAPSE_BUILD_TESTS "Build tests" OFF)
option(SYNAPSE_BUILD_EXAMPLES "Build Synapse examples" OFF)

include(FetchContent)
FetchContent_Declare(
  libwebsockets
  GIT_REPOSITORY https://libwebsockets.org/repo/libwebsockets
  GIT_TAG v4.4.2
)
set(LWS_WITH_SSL ON CACHE BOOL "" FORCE)
set(LWS_WITHOUT_TESTAPPS ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(libwebsockets)

if(TARGET websockets)
  target_compile_options(websockets PRIVATE -Wno-error=discarded-qualifiers)
endif()

add_library(synapse_core
    src/threaded_scheduler.cc
    src/websocket_common.cc
)
target_compile_features(synapse_core PUBLIC cxx_std_17)
target_include_directories(synapse_core
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)

add_library(synapse_client
    src/client.cc
)
target_link_libraries(synapse_client
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_http_client
    src/http_client.cc
)
target_link_libraries(synapse_http_client
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_http_server
    src/http_server.cc
)
target_link_libraries(synapse_http_server
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_websocket_client
    src/websocket.cc
)
target_link_libraries(synapse_websocket_client
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_udp
    src/udp.cc
)
target_link_libraries(synapse_udp
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_rle
    src/middlewares/rle.cc
)
target_link_libraries(synapse_rle
    PUBLIC
        synapse_core
)

add_library(synapse INTERFACE)
target_link_libraries(synapse INTERFACE
    synapse_client
    synapse_http_client
    synapse_http_server
    synapse_websocket_client
    synapse_udp
    synapse_rle
)

if(SYNAPSE_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

if (SYNAPSE_BUILD_EXAMPLES)
    add_subdirectory(examples)
endif()
