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

add_library(synapse
    src/http_server.cc
    src/threaded_scheduler.cc
    src/http_client.cc
    src/websocket.cc
    src/udp.cc
)

target_compile_features(synapse PUBLIC cxx_std_17)
set_target_properties(synapse PROPERTIES
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)

target_link_libraries(synapse
    PUBLIC
        websockets
)

target_include_directories(synapse
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)

if(SYNAPSE_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

if (BUILD_SYNAPSE_EXAMPLES)
    add_subdirectory(examples)
endif()
