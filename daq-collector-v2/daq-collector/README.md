# DAQ Collector (daq-edge)

자율주행 차량 센서 데이터 수집 → Kafka 전송 시스템

- **AP500**: Camera 11대 + LiDAR 5대 + IMU/GNSS/CAN
- **AP500L**: Camera 3대 + LiDAR 2대 + IMU/GNSS/CAN

**엣지(차량) 철학: 수집 + 압축 + Kafka 전송만. 판단/처리는 전부 브로커/컨슈머 서버.**

> bag file은 자율주행 모델(Apollo 등)이 로컬 SSD에 별도 기록.
> daq-collector의 SSD 기록은 선택 옵션이며 기본 비활성 상태.

---

## 디렉토리 구조

```
daq-collector/
├── common/proto/
│   ├── telemetry.proto       # IMU / GNSS / CAN
│   └── sensor.proto          # LiDAR / Camera 헤더
├── ap500/
│   ├── src/
│   │   ├── main.cpp
│   │   ├── collector.cpp
│   │   ├── collector.hpp
│   │   └── thread_safe_queue.hpp
│   ├── config/collector.yaml
│   ├── CMakeLists.txt
│   ├── Dockerfile
│   └── docker-compose.yml
├── ap500l/
│   ├── src/                  # ap500과 동일 구조 (Camera만 다름)
│   ├── config/collector.yaml
│   ├── CMakeLists.txt
│   ├── Dockerfile
│   └── docker-compose.yml
├── daq-collector.service     # systemd
├── install.sh
├── enable-ssd.sh             # SSD 기록 활성화
└── disable-ssd.sh            # SSD 기록 비활성화
```

---

## 1. 사전 준비

### 브로커 IP 설정

```yaml
# ap500/config/collector.yaml  또는  ap500l/config/collector.yaml
kafka:
  bootstrap_servers: "192.168.1.81:9094"
```

### Kafka 토픽 생성 (브로커 서버에서 1회)

```bash
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic v.telemetry \
  --partitions 8 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --config max.message.bytes=10485760

kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic v.sensor \
  --partitions 16 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --config max.message.bytes=10485760
```

| 토픽 | 파티션 | 보관 | 용도 |
|------|--------|------|------|
| v.telemetry | 8 | 7일 | IMU / GNSS / CAN |
| v.sensor | 16 | 1일 | LiDAR / Camera |

---

## 2. 빌드

### 기본 빌드 (Kafka 전송만, SSD 비활성)

```bash
# AP500
docker build -f ap500/Dockerfile -t daq-collector-ap500:1.0.0 .

# AP500L
docker build -f ap500l/Dockerfile -t daq-collector-ap500l:1.0.0 .
```

### SSD 기록 포함 빌드 (선택)

```bash
# AP500 + SSD
docker build -f ap500/Dockerfile \
  --build-arg ENABLE_SSD=ON \
  -t daq-collector-ap500-ssd:1.0.0 .

# AP500L + SSD
docker build -f ap500l/Dockerfile \
  --build-arg ENABLE_SSD=ON \
  -t daq-collector-ap500l-ssd:1.0.0 .
```

### 로컬 빌드 (Docker 없이)

```bash
apt-get install -y \
  libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
  libprotobuf-dev protobuf-compiler \
  libyaml-cpp-dev librdkafka-dev \
  libspdlog-dev libfmt-dev

# 기본
cd ap500
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)

# SSD 포함
cmake -B build -DCMAKE_BUILD_TYPE=Release -DENABLE_SSD=ON
cmake --build build -j$(nproc)
```

### CDN 배포용 tar 추출

```bash
docker save daq-collector-ap500:1.0.0     | gzip > daq-collector-ap500.tar.gz
docker save daq-collector-ap500l:1.0.0    | gzip > daq-collector-ap500l.tar.gz
docker save daq-collector-ap500-ssd:1.0.0 | gzip > daq-collector-ap500-ssd.tar.gz
```

---

## 3. 실행

### 수동 실행 (테스트)

```bash
cd ap500  && VERSION=1.0.0 docker compose up
cd ap500l && VERSION=1.0.0 docker compose up
```

### 차량 배포 (systemd 자동 시작)

```bash
chmod +x install.sh
./install.sh ap500    # AP500 차량
./install.sh ap500l   # AP500L 차량
```

install.sh 동작 순서:
1. `/opt/daq/` 에 파일 복사
2. Docker image 로드
3. systemd 등록 + enable + start
4. 이후 차량 시동 ON → 자동 수집 시작

### 상태 확인 / 제어

```bash
systemctl status  daq-collector
systemctl restart daq-collector
systemctl stop    daq-collector
docker logs daq-collector -f
```

---

## 4. 토픽 구조 및 데이터 흐름

```
v.telemetry  ←  IMU / GNSS / CAN  (Protobuf)
v.sensor     ←  LiDAR / Camera    ([SensorHeader][raw bytes])
```

### 파티션 분배

동일 key → 항상 동일 파티션 → 센서별 순서 보장

```
v.telemetry
├── partition 0: U100-AP500-01/imu
├── partition 1: U100-AP500-01/gnss
└── partition 2: U100-AP500-01/can

v.sensor
├── partition 0:  U100-AP500-01/eth_e_a   (FalconK)
├── partition 1:  U100-AP500-01/eth_e_b   (RobinW)
├── ...
├── partition 5:  U100-AP500-01/cam_front_left_down
└── ...
```

---

## 5. Message / Payload 구조

### v.telemetry

```
key:   "{vehicle_id}/imu" | "/gnss" | "/can"
value: Protobuf binary
```

| 메시지 | 주요 필드 |
|--------|----------|
| ImuFrame | vehicle_id, hw_ts_us, recv_ts_us, ax/ay/az, gx/gy/gz |
| GnssFrame | vehicle_id, hw_ts_us, lat/lon/alt/heading/speed, fix_type |
| CanFrame | vehicle_id, hw_ts_us, frame_id, data(bytes) |

### v.sensor

```
key:   "{vehicle_id}/eth_e_a" | "{vehicle_id}/cam_xxx"
value: [4B header_len][SensorHeader proto][raw payload]
```

```
Offset  Size   내용
0       4      header_len (big-endian uint32)
4       N      SensorHeader protobuf
4+N     M      raw payload
               LiDAR  → UDP raw (LZ4 Kafka 자동 압축)
               Camera → H.264 NAL bytes
```

SensorHeader 필드: vehicle_id, sensor_name, hw_ts_us, recv_ts_us, frame_seq, codec, payload_size

---

## 6. 압축 전략

| 센서 | 압축 | 위치 | 손실 |
|------|------|------|------|
| LiDAR | LZ4 | Kafka `compression.type=lz4` 자동 | 무손실 |
| Camera AP500 | H.264 HW | VPU nvv4l2h264enc | 손실 |
| Camera AP500L | H.264 SW | x264enc ultrafast | 손실 |
| IMU/GNSS/CAN | Protobuf + LZ4 | Kafka 자동 | 무손실 |

---

## 7. SSD 기록 (선택 옵션)

### 기본 동작

daq-collector는 기본적으로 **Kafka 전송만** 수행.
bag file은 자율주행 모델(Apollo 등)이 로컬 SSD에 별도로 기록하므로
daq-collector가 중복 기록할 필요 없음.

### SSD 기록이 필요한 경우

- 네트워크 불안정 환경에서 raw 백업이 필요할 때
- 브로커 없이 standalone 수집 운용할 때

### 활성화 / 비활성화

SSD 기록을 사용하려면 반드시 **ENABLE_SSD=ON 빌드 이미지**가 설치되어 있어야 함.

```bash
# SSD 기록 활성화
./enable-ssd.sh ap500 /storage

# SSD 기록 비활성화 (기본 상태 복원)
./disable-ssd.sh
```

### SSD 저장 구조

```
/storage/
└── {session_id}/              # 수집 시작 시각 (20260514_093000)
    ├── lidar/
    │   └── {vehicle_id}_{sensor}_{ts_us}.pcap
    ├── camera/
    │   └── {vehicle_id}_{sensor}_{ts_us}.h264
    └── telemetry/
        └── {vehicle_id}_{sensor}_{ts_us}.bin
```

---

## 8. 브로커에 쌓이는 구조 (Consumer 관점)

```
v.telemetry
offset 0: key="U100-01/imu",  value=ImuFrame proto
offset 1: key="U100-01/gnss", value=GnssFrame proto
offset 2: key="U100-01/can",  value=CanFrame proto

v.sensor
offset 0: key="U100-01/eth_e_a",             value=[hdr][lidar pcap]
offset 1: key="U100-01/cam_front_left_down", value=[hdr][h264]
```

Consumer 파싱:
```python
# telemetry
from proto.telemetry_pb2 import ImuFrame
f = ImuFrame()
f.ParseFromString(msg.value())

# sensor
import struct
raw = msg.value()
hdr_len = struct.unpack(">I", raw[:4])[0]
from proto.sensor_pb2 import SensorHeader
hdr = SensorHeader()
hdr.ParseFromString(raw[4:4+hdr_len])
payload = raw[4+hdr_len:]
```

---

## 9. 예상 처리량

| 플랫폼 | 합계 대역폭 | 비고 |
|--------|-----------|------|
| AP500 | 86 Mbps | Camera 11 + LiDAR 5 |
| AP500L | 24 Mbps | Camera 3 + LiDAR 2 |

5G 실환경 50~150 Mbps 기준 둘 다 안정 범위.

---

## 10. 트러블슈팅

```bash
# LiDAR 수신 안 됨
ip link show eth_e_a
tcpdump -i eth_e_a -c 10

# Camera 안 뜸 (AP500L)
ls /dev/video*
gst-launch-1.0 v4l2src device=/dev/video0 ! \
  video/x-raw,width=1920,height=1080,framerate=30/1 ! \
  videoconvert ! x264enc tune=zerolatency ! fakesink

# Kafka 연결 확인
kafka-broker-api-versions.sh --bootstrap-server 192.168.1.81:9094

# Kafka lag 확인
kafka-consumer-groups.sh \
  --bootstrap-server 192.168.1.81:9094 \
  --describe --group daq-consumer-group
```
