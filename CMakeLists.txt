cmake_minimum_required(VERSION 3.15)
project(synapse VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

option(SYNAPSE_BUILD_TESTS "Build tests" ON)

add_library(synapse
    src/server.cpp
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
