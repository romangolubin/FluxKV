cmake_minimum_required(VERSION 3.24)
project(FluxKV VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
find_package(Threads REQUIRED)

include(FetchContent)
FetchContent_Declare(asio
    URL https://codeload.github.com/chriskohlhoff/asio/tar.gz/refs/tags/asio-1-32-0
    URL_HASH SHA256=f1b94b80eeb00bb63a3c8cef5047d4e409df4d8a3fe502305976965827d95672
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
FetchContent_MakeAvailable(asio)
add_library(fluxkv_asio INTERFACE)
target_include_directories(fluxkv_asio SYSTEM INTERFACE "${asio_SOURCE_DIR}/asio/include")
target_compile_definitions(fluxkv_asio INTERFACE ASIO_STANDALONE)
target_link_libraries(fluxkv_asio INTERFACE Threads::Threads)
if(WIN32)
    target_compile_definitions(fluxkv_asio INTERFACE _WIN32_WINNT=0x0601)
    target_link_libraries(fluxkv_asio INTERFACE ws2_32 mswsock)
endif()

add_library(fluxkv_core STATIC src/store.cpp src/persistence.cpp src/protocol.cpp)
target_include_directories(fluxkv_core PUBLIC include)
target_link_libraries(fluxkv_core PUBLIC Threads::Threads)

add_library(fluxkv_net STATIC src/server.cpp)
target_link_libraries(fluxkv_net PUBLIC fluxkv_core fluxkv_asio)

add_executable(fluxkv_server src/server_main.cpp)
target_link_libraries(fluxkv_server PRIVATE fluxkv_net)
add_executable(fluxkv_cli src/cli.cpp)
target_link_libraries(fluxkv_cli PRIVATE fluxkv_asio)
add_executable(fluxkv_bench src/benchmark.cpp)
target_link_libraries(fluxkv_bench PRIVATE fluxkv_asio)

include(CTest)
if(BUILD_TESTING)
    add_executable(fluxkv_store_tests tests/store_tests.cpp)
    target_link_libraries(fluxkv_store_tests PRIVATE fluxkv_core)
    add_executable(fluxkv_tcp_tests tests/tcp_tests.cpp)
    target_link_libraries(fluxkv_tcp_tests PRIVATE fluxkv_net)
    add_test(NAME store COMMAND fluxkv_store_tests)
    add_test(NAME tcp COMMAND fluxkv_tcp_tests)
    set_tests_properties(store tcp PROPERTIES TIMEOUT 20)
endif()
