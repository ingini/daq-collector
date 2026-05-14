FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    build-essential cmake git \
    libgstreamer1.0-dev \
    libgstreamer-plugins-base1.0-dev \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    gstreamer1.0-plugins-ugly \
    gstreamer1.0-plugins-base \
    libgstreamer-plugins-bad1.0-dev \
    libx264-dev \
    libprotobuf-dev protobuf-compiler \
    libyaml-cpp-dev \
    librdkafka-dev \
    libspdlog-dev \
    libfmt-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY common/proto/          /build/common/proto/
COPY ap500l/CMakeLists.txt  /build/ap500l/
COPY ap500l/src/            /build/ap500l/src/

ARG ENABLE_SSD=OFF

RUN cd ap500l && \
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
    gstreamer1.0-plugins-base \
    libx264-163 \
    libprotobuf23 \
    libyaml-cpp0.7 \
    librdkafka1 \
    libfmt8 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=0 /build/ap500l/build/daq-collector /app/
COPY ap500l/config/ /app/config/

CMD ["/app/daq-collector", "/app/config/collector.yaml"]
