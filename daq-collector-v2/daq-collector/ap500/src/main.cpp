#include "collector.hpp"
#include <yaml-cpp/yaml.h>
#include <spdlog/spdlog.h>
#include <csignal>

static std::atomic<bool> g_running{true};

void sigHandler(int) { g_running = false; }

Config loadConfig(const std::string& path) {
    YAML::Node y = YAML::LoadFile(path);
    Config cfg;
    cfg.vehicle_id       = y["vehicle_id"].as<std::string>();
    cfg.kafka_bootstrap  = y["kafka"]["bootstrap_servers"].as<std::string>();
    cfg.topic_telemetry  = y["kafka"]["topic_telemetry"].as<std::string>();
    cfg.topic_sensor     = y["kafka"]["topic_sensor"].as<std::string>();
    cfg.imu_host         = y["imu_gnss"]["host"].as<std::string>();
    cfg.imu_port         = y["imu_gnss"]["port"].as<uint16_t>();
    cfg.can_port         = y["can"]["port"].as<uint16_t>();
    // SSD (옵션, 없으면 비활성)
    if (y["ssd"]) {
        cfg.ssd_enabled = y["ssd"]["enabled"].as<bool>(false);
        cfg.ssd_mount   = y["ssd"]["mount"].as<std::string>("/storage");
    }

    for (const auto& n : y["lidars"]) {
        cfg.lidars.push_back({
            n["name"].as<std::string>(),
            n["iface"].as<std::string>(),
            n["ip"].as<std::string>()
        });
    }
    for (const auto& n : y["cameras"]) {
        cfg.cameras.push_back({
            n["name"].as<std::string>(),
            n["port"].as<uint16_t>()
        });
    }
    return cfg;
}

int main(int argc, char* argv[]) {
    gst_init(&argc, &argv);
    std::signal(SIGINT,  sigHandler);
    std::signal(SIGTERM, sigHandler);

    std::string cfg_path = (argc > 1) ? argv[1] : "/app/config/collector.yaml";
    spdlog::info("[main] loading config: {}", cfg_path);

    Config cfg = loadConfig(cfg_path);
    DaqCollector collector(cfg);
    collector.start();

    while (g_running) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    spdlog::info("[main] shutdown...");
    collector.stop();
    return 0;
}
