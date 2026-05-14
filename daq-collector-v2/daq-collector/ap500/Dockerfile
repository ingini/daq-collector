FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    build-essential cmake git \
    libgstreamer1.0-dev \
    libgstreamer-plugins-base1.0-dev \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    gstreamer1.0-plugins-ugly \
    libprotobuf-dev protobuf-compiler \
    libyaml-cpp-dev \
    librdkafka-dev \
    libspdlog-dev \
    libfmt-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY common/proto/         /build/common/proto/
COPY ap500/CMakeLists.txt  /build/ap500/
COPY ap500/src/            /build/ap500/src/

# ENABLE_SSD=ON/OFF 빌드 arg (기본 OFF)
ARG ENABLE_SSD=OFF

RUN cd ap500 && \
    cmake -B build -DCMAKE_BUILD_TYPE=Release -DENABLE_SSD=${ENABLE_SSD} && \
    cmake --build build -j$(nproc)

# ── runtime image ──
FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    libgstreamer1.0-0 \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    gstreamer1.0-plugins-ugly \
    libprotobuf23 \
    libyaml-cpp0.7 \
    librdkafka1 \
    libfmt8 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=0 /build/ap500/build/daq-collector /app/
COPY ap500/config/ /app/config/

CMD ["/app/daq-collector", "/app/config/collector.yaml"]
