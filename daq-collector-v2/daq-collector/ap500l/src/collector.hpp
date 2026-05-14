#pragma once
#include <string>
#include <vector>
#include <thread>
#include <atomic>
#include <fstream>
#include <filesystem>
#include <chrono>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <net/ethernet.h>
#include <linux/if_packet.h>
#include <net/if.h>
#include <sys/ioctl.h>
#include <gst/gst.h>
#include <gst/app/gstappsink.h>
#include <librdkafka/rdkafka.h>
#include <fmt/format.h>
#include <fmt/chrono.h>
#include "proto/telemetry.pb.h"
#include "proto/sensor.pb.h"
#include "thread_safe_queue.hpp"

struct LidarConfig {
    std::string name;   // eth_e_a ~ eth_e_e
    std::string iface;  // 네트워크 인터페이스명
    std::string ip;     // 192.168.20.201~205
};

struct CameraConfig {
    std::string name;   // cam_front_left_down 등
    uint16_t    port;   // UDP 수신 포트
};

struct Config {
    std::string vehicle_id;
    std::string kafka_bootstrap;
    std::string topic_telemetry;
    std::string topic_sensor;
    std::string imu_host;
    uint16_t    imu_port;
    uint16_t    can_port;
    // SSD 기록 (ENABLE_SSD=true 일 때만 사용)
    bool        ssd_enabled = false;
    std::string ssd_mount;
    std::vector<LidarConfig>  lidars;
    std::vector<CameraConfig> cameras;
};

#ifdef ENABLE_SSD
struct SsdItem {
    std::string key;
    uint64_t    ts_us;
    std::string data;
    std::string ext;
};
#endif

// BynavX1 NMEA/Binary 파싱 결과
// key → proto bytes
std::vector<std::pair<std::string, std::string>>
parseBynavX1(const char* buf, ssize_t n,
             uint64_t recv_ts, const std::string& vehicle_id);

class DaqCollector {
public:
    explicit DaqCollector(const Config& cfg);
    ~DaqCollector();
    void start();
    void stop();

private:
    void imuGnssThread();
    void canThread();
    void lidarThread(const LidarConfig& lidar);
    void cameraThread(const CameraConfig& cam);
    void kafkaPollThread();
#ifdef ENABLE_SSD
    void ssdWriterThread();
#endif

    void     kafkaProduce(rd_kafka_topic_t* topic,
                          const std::string& key,
                          const std::string& payload);
    uint64_t nowUs();

    Config              cfg_;
    std::atomic<bool>   running_;
    std::vector<std::thread> threads_;

    rd_kafka_t*       producer_        = nullptr;
    rd_kafka_topic_t* topic_telemetry_ = nullptr;
    rd_kafka_topic_t* topic_sensor_    = nullptr;

#ifdef ENABLE_SSD
    ThreadSafeQueue<SsdItem> ssdQueue_;
#endif
};
