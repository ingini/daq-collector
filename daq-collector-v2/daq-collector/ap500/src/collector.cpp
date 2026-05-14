#include "collector.hpp"
#include <spdlog/spdlog.h>

DaqCollector::DaqCollector(const Config& cfg) : cfg_(cfg), running_(false) {
    // librdkafka producer 초기화
    std::string errstr;
    rd_kafka_conf_t* kconf = rd_kafka_conf_new();
    rd_kafka_conf_set(kconf, "bootstrap.servers",
                      cfg_.kafka_bootstrap.c_str(), errstr.data(), errstr.size());
    rd_kafka_conf_set(kconf, "compression.type", "lz4",
                      errstr.data(), errstr.size());
    rd_kafka_conf_set(kconf, "message.max.bytes", "10485760",
                      errstr.data(), errstr.size());
    rd_kafka_conf_set(kconf, "queue.buffering.max.ms", "50",
                      errstr.data(), errstr.size());

    producer_ = rd_kafka_new(RD_KAFKA_PRODUCER, kconf,
                             errstr.data(), errstr.size());
    if (!producer_) {
        throw std::runtime_error("Kafka producer init failed: " + errstr);
    }

    topic_telemetry_ = rd_kafka_topic_new(producer_,
                                          cfg_.topic_telemetry.c_str(), nullptr);
    topic_sensor_    = rd_kafka_topic_new(producer_,
                                          cfg_.topic_sensor.c_str(), nullptr);

    spdlog::info("[DaqCollector] Kafka connected: {}", cfg_.kafka_bootstrap);
}

DaqCollector::~DaqCollector() {
    stop();
    if (topic_telemetry_) rd_kafka_topic_destroy(topic_telemetry_);
    if (topic_sensor_)    rd_kafka_topic_destroy(topic_sensor_);
    if (producer_) {
        rd_kafka_flush(producer_, 10000);
        rd_kafka_destroy(producer_);
    }
}

void DaqCollector::start() {
    running_ = true;

    // IMU/GNSS thread
    threads_.emplace_back(&DaqCollector::imuGnssThread, this);

    // CAN thread
    threads_.emplace_back(&DaqCollector::canThread, this);

    // LiDAR threads (5대)
    for (const auto& lidar : cfg_.lidars) {
        threads_.emplace_back(&DaqCollector::lidarThread, this, lidar);
    }

    // Camera threads (11대)
    for (const auto& cam : cfg_.cameras) {
        threads_.emplace_back(&DaqCollector::cameraThread, this, cam);
    }

    // SSD writer thread (ENABLE_SSD 빌드 + ssd_enabled 설정 둘 다 true 일 때만)
#ifdef ENABLE_SSD
    if (cfg_.ssd_enabled) {
        threads_.emplace_back(&DaqCollector::ssdWriterThread, this);
        spdlog::info("[DaqCollector] SSD 기록 활성화: {}", cfg_.ssd_mount);
    }
#endif

    // Kafka poll thread
    threads_.emplace_back(&DaqCollector::kafkaPollThread, this);

    spdlog::info("[DaqCollector] All threads started. vehicle_id={}", cfg_.vehicle_id);
}

void DaqCollector::stop() {
    running_ = false;
    for (auto& t : threads_) {
        if (t.joinable()) t.join();
    }
    threads_.clear();
}

// ─────────────────────────────────────────────
// IMU / GNSS  (BynavX1 TCP:1111)
// ─────────────────────────────────────────────
void DaqCollector::imuGnssThread() {
    spdlog::info("[IMU/GNSS] thread start");
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(cfg_.imu_port);
    inet_pton(AF_INET, cfg_.imu_host.c_str(), &addr.sin_addr);

    while (running_) {
        if (::connect(sock, (sockaddr*)&addr, sizeof(addr)) < 0) {
            spdlog::warn("[IMU/GNSS] connect failed, retry 1s");
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        spdlog::info("[IMU/GNSS] connected {}:{}", cfg_.imu_host, cfg_.imu_port);

        char buf[4096];
        while (running_) {
            ssize_t n = ::recv(sock, buf, sizeof(buf), 0);
            if (n <= 0) break;

            uint64_t recv_ts = nowUs();

            // NMEA 파싱 → Protobuf 직렬화
            auto frames = parseBynavX1(buf, n, recv_ts, cfg_.vehicle_id);
            for (auto& [key, payload] : frames) {
                kafkaProduce(topic_telemetry_, key, payload);
            }
        }
        spdlog::warn("[IMU/GNSS] disconnected, reconnect...");
    }
    ::close(sock);
}

// ─────────────────────────────────────────────
// CAN  (UdpCAN UDP:55535)
// ─────────────────────────────────────────────
void DaqCollector::canThread() {
    spdlog::info("[CAN] thread start");
    int sock = ::socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(cfg_.can_port);
    addr.sin_addr.s_addr = INADDR_ANY;
    ::bind(sock, (sockaddr*)&addr, sizeof(addr));

    uint8_t buf[256];
    while (running_) {
        ssize_t n = ::recv(sock, buf, sizeof(buf), 0);
        if (n <= 0) continue;

        uint64_t recv_ts = nowUs();
        std::string key  = cfg_.vehicle_id + "/can";

        // CAN Protobuf 직렬화
        daq::CanFrame frame;
        frame.set_vehicle_id(cfg_.vehicle_id);
        frame.set_recv_ts_us(recv_ts);
        // raw CAN frame 파싱 (frame_id 4byte + data)
        if (n >= 4) {
            uint32_t fid;
            memcpy(&fid, buf, 4);
            frame.set_frame_id(ntohl(fid));
            frame.set_data(buf + 4, n - 4);
        }

        std::string payload;
        frame.SerializeToString(&payload);
        kafkaProduce(topic_telemetry_, key, payload);
    }
    ::close(sock);
}

// ─────────────────────────────────────────────
// LiDAR  (AF_PACKET raw socket per interface)
// ─────────────────────────────────────────────
void DaqCollector::lidarThread(const LidarConfig& lidar) {
    spdlog::info("[LiDAR] {} thread start (iface={})", lidar.name, lidar.iface);

    // AF_PACKET으로 해당 인터페이스 raw 수신
    int sock = ::socket(AF_PACKET, SOCK_RAW, htons(ETH_P_IP));
    if (sock < 0) {
        spdlog::error("[LiDAR] {} AF_PACKET socket failed", lidar.name);
        return;
    }

    // 인터페이스 바인딩
    struct ifreq ifr{};
    strncpy(ifr.ifr_name, lidar.iface.c_str(), IFNAMSIZ - 1);
    ioctl(sock, SIOCGIFINDEX, &ifr);

    struct sockaddr_ll sll{};
    sll.sll_family   = AF_PACKET;
    sll.sll_ifindex  = ifr.ifr_ifindex;
    sll.sll_protocol = htons(ETH_P_IP);
    ::bind(sock, (sockaddr*)&sll, sizeof(sll));

    // 링버퍼 (MMAP packet socket - zero copy)
    struct tpacket_req req{};
    req.tp_block_size = 1 << 22;  // 4MB block
    req.tp_frame_size = 1 << 11;  // 2KB frame
    req.tp_block_nr   = 8;
    req.tp_frame_nr   = req.tp_block_size / req.tp_frame_size * req.tp_block_nr;
    setsockopt(sock, SOL_PACKET, PACKET_RX_RING, &req, sizeof(req));

    uint8_t pktbuf[65536];
    uint64_t frame_seq = 0;

    while (running_) {
        ssize_t n = ::recv(sock, pktbuf, sizeof(pktbuf), 0);
        if (n <= 0) continue;

        uint64_t recv_ts = nowUs();
        std::string key  = cfg_.vehicle_id + "/" + lidar.name;

        // SensorHeader Protobuf
        daq::SensorHeader hdr;
        hdr.set_vehicle_id(cfg_.vehicle_id);
        hdr.set_sensor_name(lidar.name);
        hdr.set_recv_ts_us(recv_ts);
        hdr.set_frame_seq(frame_seq++);
        hdr.set_codec("lz4");
        hdr.set_payload_size(n);

        std::string hdr_bytes;
        hdr.SerializeToString(&hdr_bytes);

        // header + raw payload 합쳐서 전송
        // (LZ4 압축은 Kafka compression.type=lz4 로 자동 처리)
        std::string msg;
        uint32_t hdr_len = htonl(hdr_bytes.size());
        msg.append((char*)&hdr_len, 4);
        msg.append(hdr_bytes);
        msg.append((char*)pktbuf, n);

        kafkaProduce(topic_sensor_, key, msg);

#ifdef ENABLE_SSD
        if (cfg_.ssd_enabled)
            ssdQueue_.push({key, recv_ts, std::string((char*)pktbuf, n), "pcap"});
#endif
    }
    ::close(sock);
}

// ─────────────────────────────────────────────
// Camera  (GStreamer appsink, H.264 UDP 수신)
// ─────────────────────────────────────────────
void DaqCollector::cameraThread(const CameraConfig& cam) {
    spdlog::info("[Camera] {} thread start (port={})", cam.name, cam.port);

    // GStreamer pipeline: UDP H.264 수신 → appsink
    std::string pipeline_str = fmt::format(
        "udpsrc port={} caps=\"application/x-rtp,encoding-name=H264\" ! "
        "rtph264depay ! "
        "appsink name=sink max-buffers=10 drop=true sync=false",
        cam.port
    );

    GError* err = nullptr;
    GstElement* pipeline = gst_parse_launch(pipeline_str.c_str(), &err);
    if (!pipeline || err) {
        spdlog::error("[Camera] {} pipeline failed: {}", cam.name,
                      err ? err->message : "unknown");
        return;
    }

    GstElement* appsink = gst_bin_get_by_name(GST_BIN(pipeline), "sink");
    gst_element_set_state(pipeline, GST_STATE_PLAYING);

    uint64_t frame_seq = 0;

    while (running_) {
        GstSample* sample = gst_app_sink_try_pull_sample(
            GST_APP_SINK(appsink), GST_SECOND);
        if (!sample) continue;

        GstBuffer* buffer = gst_sample_get_buffer(sample);
        GstMapInfo map;
        gst_buffer_map(buffer, &map, GST_MAP_READ);

        uint64_t recv_ts = nowUs();
        std::string key  = cfg_.vehicle_id + "/" + cam.name;

        daq::SensorHeader hdr;
        hdr.set_vehicle_id(cfg_.vehicle_id);
        hdr.set_sensor_name(cam.name);
        hdr.set_recv_ts_us(recv_ts);
        hdr.set_frame_seq(frame_seq++);
        hdr.set_codec("h264");
        hdr.set_payload_size(map.size);

        std::string hdr_bytes;
        hdr.SerializeToString(&hdr_bytes);

        std::string msg;
        uint32_t hdr_len = htonl(hdr_bytes.size());
        msg.append((char*)&hdr_len, 4);
        msg.append(hdr_bytes);
        msg.append((char*)map.data, map.size);

        kafkaProduce(topic_sensor_, key, msg);

#ifdef ENABLE_SSD
        if (cfg_.ssd_enabled)
            ssdQueue_.push({key, recv_ts,
                            std::string((char*)map.data, map.size), "h264"});
#endif

        gst_buffer_unmap(buffer, &map);
        gst_sample_unref(sample);
    }

    gst_element_set_state(pipeline, GST_STATE_NULL);
    gst_object_unref(appsink);
    gst_object_unref(pipeline);
}

// ─────────────────────────────────────────────
// SSD Writer (ENABLE_SSD 빌드 시에만 컴파일)
// ─────────────────────────────────────────────
#ifdef ENABLE_SSD
void DaqCollector::ssdWriterThread() {
    spdlog::info("[SSD] writer thread start → {}", cfg_.ssd_mount);
    namespace fs = std::filesystem;

    auto session_id = fmt::format("{:%Y%m%d_%H%M%S}",
                                  fmt::localtime(std::time(nullptr)));
    fs::path base = fs::path(cfg_.ssd_mount) / session_id;
    fs::create_directories(base / "lidar");
    fs::create_directories(base / "camera");
    fs::create_directories(base / "telemetry");

    while (running_ || !ssdQueue_.empty()) {
        SsdItem item;
        if (!ssdQueue_.pop(item, std::chrono::milliseconds(100))) continue;

        std::string subdir = "telemetry";
        if (item.key.find("eth_e") != std::string::npos) subdir = "lidar";
        else if (item.key.find("cam_") != std::string::npos) subdir = "camera";

        std::string fname = fmt::format("{}/{}_{}.{}",
            (base / subdir).string(),
            item.key, item.ts_us, item.ext);
        std::replace(fname.begin(), fname.end(), '/', '_');

        std::ofstream ofs(fname, std::ios::binary | std::ios::app);
        ofs.write(item.data.data(), item.data.size());
    }
    spdlog::info("[SSD] writer thread 종료");
}
#endif

// ─────────────────────────────────────────────
// Kafka poll (delivery report)
// ─────────────────────────────────────────────
void DaqCollector::kafkaPollThread() {
    while (running_) {
        rd_kafka_poll(producer_, 100);
    }
}

void DaqCollector::kafkaProduce(rd_kafka_topic_t* topic,
                                 const std::string& key,
                                 const std::string& payload) {
    rd_kafka_produce(
        topic,
        RD_KAFKA_PARTITION_UA,
        RD_KAFKA_MSG_F_COPY,
        (void*)payload.data(), payload.size(),
        key.data(), key.size(),
        nullptr
    );
}

uint64_t DaqCollector::nowUs() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}
