#include "collector.hpp"
#include <spdlog/spdlog.h>

// AP500L 특이사항:
// - GPU 없음 → Camera는 v4l2src + x264enc (sw 인코딩)
// - Camera 2~3대, LiDAR 2대로 부하 낮음
// - SSD 기록은 ENABLE_SSD 빌드 + ssd_enabled: true 일 때만 동작

DaqCollector::DaqCollector(const Config& cfg) : cfg_(cfg), running_(false) {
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
    if (!producer_)
        throw std::runtime_error("Kafka producer init failed");

    topic_telemetry_ = rd_kafka_topic_new(producer_,
                                          cfg_.topic_telemetry.c_str(), nullptr);
    topic_sensor_    = rd_kafka_topic_new(producer_,
                                          cfg_.topic_sensor.c_str(), nullptr);

    spdlog::info("[DaqCollector AP500L] ready. vehicle={}", cfg_.vehicle_id);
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
    threads_.emplace_back(&DaqCollector::imuGnssThread, this);
    threads_.emplace_back(&DaqCollector::canThread, this);
    for (const auto& lidar : cfg_.lidars)
        threads_.emplace_back(&DaqCollector::lidarThread, this, lidar);
    for (const auto& cam : cfg_.cameras)
        threads_.emplace_back(&DaqCollector::cameraThread, this, cam);

#ifdef ENABLE_SSD
    if (cfg_.ssd_enabled) {
        threads_.emplace_back(&DaqCollector::ssdWriterThread, this);
        spdlog::info("[DaqCollector AP500L] SSD 기록 활성화: {}", cfg_.ssd_mount);
    }
#endif

    threads_.emplace_back(&DaqCollector::kafkaPollThread, this);
    spdlog::info("[DaqCollector AP500L] all threads started");
}

void DaqCollector::stop() {
    running_ = false;
    for (auto& t : threads_)
        if (t.joinable()) t.join();
    threads_.clear();
}

// IMU/GNSS
void DaqCollector::imuGnssThread() {
    spdlog::info("[IMU/GNSS] start");
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(cfg_.imu_port);
    inet_pton(AF_INET, cfg_.imu_host.c_str(), &addr.sin_addr);

    while (running_) {
        if (::connect(sock, (sockaddr*)&addr, sizeof(addr)) < 0) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        char buf[4096];
        while (running_) {
            ssize_t n = ::recv(sock, buf, sizeof(buf), 0);
            if (n <= 0) break;
            uint64_t recv_ts = nowUs();
            auto frames = parseBynavX1(buf, n, recv_ts, cfg_.vehicle_id);
            for (auto& [key, payload] : frames)
                kafkaProduce(topic_telemetry_, key, payload);
        }
    }
    ::close(sock);
}

// CAN
void DaqCollector::canThread() {
    spdlog::info("[CAN] start");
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
        daq::CanFrame frame;
        frame.set_vehicle_id(cfg_.vehicle_id);
        frame.set_recv_ts_us(recv_ts);
        if (n >= 4) {
            uint32_t fid; memcpy(&fid, buf, 4);
            frame.set_frame_id(ntohl(fid));
            frame.set_data(buf + 4, n - 4);
        }
        std::string payload; frame.SerializeToString(&payload);
        kafkaProduce(topic_telemetry_, key, payload);
    }
    ::close(sock);
}

// LiDAR (AF_PACKET)
void DaqCollector::lidarThread(const LidarConfig& lidar) {
    spdlog::info("[LiDAR] {} start", lidar.name);
    int sock = ::socket(AF_PACKET, SOCK_RAW, htons(ETH_P_IP));
    if (sock < 0) return;

    struct ifreq ifr{};
    strncpy(ifr.ifr_name, lidar.iface.c_str(), IFNAMSIZ - 1);
    ioctl(sock, SIOCGIFINDEX, &ifr);

    struct sockaddr_ll sll{};
    sll.sll_family   = AF_PACKET;
    sll.sll_ifindex  = ifr.ifr_ifindex;
    sll.sll_protocol = htons(ETH_P_IP);
    ::bind(sock, (sockaddr*)&sll, sizeof(sll));

    uint8_t pktbuf[65536];
    uint64_t frame_seq = 0;
    while (running_) {
        ssize_t n = ::recv(sock, pktbuf, sizeof(pktbuf), 0);
        if (n <= 0) continue;
        uint64_t recv_ts = nowUs();
        std::string key  = cfg_.vehicle_id + "/" + lidar.name;

        daq::SensorHeader hdr;
        hdr.set_vehicle_id(cfg_.vehicle_id);
        hdr.set_sensor_name(lidar.name);
        hdr.set_recv_ts_us(recv_ts);
        hdr.set_frame_seq(frame_seq++);
        hdr.set_codec("lz4");
        hdr.set_payload_size(n);

        std::string hdr_bytes; hdr.SerializeToString(&hdr_bytes);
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

// Camera - AP500L: v4l2src + x264enc (sw 인코딩, GPU 없음)
void DaqCollector::cameraThread(const CameraConfig& cam) {
    spdlog::info("[Camera] {} start (device={})", cam.name, cam.device);

    std::string pipeline_str = fmt::format(
        "v4l2src device={} ! "
        "video/x-raw,width=1920,height=1080,framerate=30/1 ! "
        "videoconvert ! "
        "x264enc tune=zerolatency speed-preset=ultrafast bitrate=2000 ! "
        "appsink name=sink max-buffers=5 drop=true sync=false",
        cam.device
    );

    GError* err = nullptr;
    GstElement* pipeline = gst_parse_launch(pipeline_str.c_str(), &err);
    if (!pipeline || err) {
        spdlog::error("[Camera] {} failed: {}", cam.name,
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

        std::string hdr_bytes; hdr.SerializeToString(&hdr_bytes);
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

// SSD Writer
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
            (base / subdir).string(), item.key, item.ts_us, item.ext);
        std::replace(fname.begin(), fname.end(), '/', '_');

        std::ofstream ofs(fname, std::ios::binary | std::ios::app);
        ofs.write(item.data.data(), item.data.size());
    }
    spdlog::info("[SSD] writer thread 종료");
}
#endif

void DaqCollector::kafkaPollThread() {
    while (running_) rd_kafka_poll(producer_, 100);
}

void DaqCollector::kafkaProduce(rd_kafka_topic_t* topic,
                                 const std::string& key,
                                 const std::string& payload) {
    rd_kafka_produce(topic, RD_KAFKA_PARTITION_UA, RD_KAFKA_MSG_F_COPY,
                     (void*)payload.data(), payload.size(),
                     key.data(), key.size(), nullptr);
}

uint64_t DaqCollector::nowUs() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
