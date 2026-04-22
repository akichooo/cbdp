cmake_minimum_required(VERSION 3.16)
project(lab2-distributed-shuffle LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(CURL REQUIRED)
find_package(Threads REQUIRED)

# Common library (networking, protocol, HTTP client, storage backends)
add_library(common STATIC
    src/common/networking.cpp
    src/common/protocol.cpp
    src/common/http.cpp
    src/common/partitioner.cpp
    src/common/storage.cpp
    src/common/storage_peer.cpp
)
target_include_directories(common PUBLIC src)
target_link_libraries(common PUBLIC CURL::libcurl Threads::Threads)

# Coordinator
add_executable(coordinator src/coordinator.cpp)
target_link_libraries(coordinator PRIVATE common)

# Worker (handles both map and merge phases)
add_executable(worker src/worker.cpp)
target_link_libraries(worker PRIVATE common)

# Unit tests
enable_testing()
add_executable(test_storage tests/test_storage.cpp)
target_link_libraries(test_storage PRIVATE common)
add_test(NAME test_storage COMMAND test_storage)

add_executable(test_protocol tests/test_protocol.cpp)
target_link_libraries(test_protocol PRIVATE common)
add_test(NAME test_protocol COMMAND test_protocol)
