cmake_minimum_required(VERSION 3.16)
project(daq-collector-ap500 CXX)
set(CMAKE_CXX_STANDARD 17)

find_package(PkgConfig REQUIRED)
pkg_check_modules(GST REQUIRED gstreamer-1.0 gstreamer-app-1.0)
find_package(Protobuf REQUIRED)
find_package(yaml-cpp REQUIRED)

# librdkafka
find_library(RDKAFKA_LIB rdkafka REQUIRED)
find_path(RDKAFKA_INC librdkafka/rdkafka.h REQUIRED)

# spdlog / fmt
find_package(spdlog REQUIRED)
find_package(fmt REQUIRED)

# Protobuf 생성
protobuf_generate_cpp(PROTO_SRC PROTO_HDR
    ../common/proto/telemetry.proto
    ../common/proto/sensor.proto
)

add_executable(daq-collector
    src/main.cpp
    src/collector.cpp
    ${PROTO_SRC}
)

# SSD 기록 활성화 옵션 (기본 OFF)
# cmake -DENABLE_SSD=ON ... 으로 빌드 시 활성화
option(ENABLE_SSD "Enable SSD local recording" OFF)
if(ENABLE_SSD)
    target_compile_definitions(daq-collector PRIVATE ENABLE_SSD)
    message(STATUS "[daq-collector] SSD 기록 활성화")
endif()

target_include_directories(daq-collector PRIVATE
    src
    ${GST_INCLUDE_DIRS}
    ${RDKAFKA_INC}
    ${CMAKE_CURRENT_BINARY_DIR}
)

target_link_libraries(daq-collector
    ${GST_LIBRARIES}
    ${Protobuf_LIBRARIES}
    ${RDKAFKA_LIB}
    yaml-cpp
    spdlog::spdlog
    fmt::fmt
    pthread
)
