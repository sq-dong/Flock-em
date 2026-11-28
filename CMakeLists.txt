cmake_minimum_required(VERSION 3.16)
project(Flock LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_compile_options(-O3 -march=native -Wall -Wextra -Wno-unused-parameter)

find_library(IBVERBS_LIB ibverbs REQUIRED)

include_directories(${CMAKE_SOURCE_DIR}/include)

add_library(flock STATIC
  src/rdma.cc
  src/ring.cc
  src/endpoint.cc
)
target_link_libraries(flock PUBLIC ${IBVERBS_LIB} pthread)

add_executable(flock_echo_server examples/echo_server.cc)
target_link_libraries(flock_echo_server PRIVATE flock)

add_executable(flock_echo_client examples/echo_client.cc)
target_link_libraries(flock_echo_client PRIVATE flock)

add_executable(flock_bench examples/bench.cc)
target_link_libraries(flock_bench PRIVATE flock)

add_executable(flock_sim_fanin examples/sim_fanin.cc)
target_link_libraries(flock_sim_fanin PRIVATE flock)

add_executable(flock_paper_bench examples/paper_bench.cc)
target_link_libraries(flock_paper_bench PRIVATE flock)
