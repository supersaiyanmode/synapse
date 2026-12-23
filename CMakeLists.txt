cmake_minimum_required(VERSION 3.15)
project(synapse VERSION 0.1.0 LANGUAGES CXX)

option(SYNAPSE_BUILD_TESTS "Build tests" OFF)
option(SYNAPSE_BUILD_EXAMPLES "Build Synapse examples" OFF)

include(FetchContent)
FetchContent_Declare(
  libwebsockets
  GIT_REPOSITORY https://libwebsockets.org/repo/libwebsockets
  GIT_TAG v5.1.0
)
set(LWS_WITH_SSL ON CACHE BOOL "" FORCE)
set(LWS_WITH_HTTP3 OFF CACHE BOOL "" FORCE)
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
set_target_properties(synapse_core PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_include_directories(synapse_core
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)

add_library(synapse_client
    src/client.cc
    src/http_client.cc
    src/websocket.cc
)
target_compile_features(synapse_client PUBLIC cxx_std_17)
set_target_properties(synapse_client PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_link_libraries(synapse_client
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_server
    src/http_server.cc
)
target_compile_features(synapse_server PUBLIC cxx_std_17)
set_target_properties(synapse_server PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_link_libraries(synapse_server
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_udp
    src/udp.cc
)
target_compile_features(synapse_udp PUBLIC cxx_std_17)
set_target_properties(synapse_udp PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_link_libraries(synapse_udp
    PUBLIC
        synapse_core
        websockets
)

add_library(synapse_rle
    src/middlewares/rle.cc
)
target_compile_features(synapse_rle PUBLIC cxx_std_17)
set_target_properties(synapse_rle PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_link_libraries(synapse_rle
    PUBLIC
        synapse_core
)

add_library(synapse INTERFACE)
target_compile_features(synapse INTERFACE cxx_std_17)
target_link_libraries(synapse INTERFACE
    synapse_client
    synapse_server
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
