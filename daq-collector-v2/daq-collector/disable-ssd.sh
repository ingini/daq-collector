#!/bin/bash
# disable-ssd.sh
# SSD 기록 모드 비활성화 (기본 상태로 복원)
# ============================================================
set -e

CONFIG="/opt/daq/config/collector.yaml"

echo "[disable-ssd] SSD 기록 비활성화"

sed -i "s/enabled: true/enabled: false/" $CONFIG

echo "[disable-ssd] config 수정 완료:"
grep -A2 "^ssd:" $CONFIG

echo "[disable-ssd] daq-collector 재시작..."
systemctl restart daq-collector
sleep 3
systemctl status daq-collector --no-pager

echo "[disable-ssd] 완료. Kafka 전송 전용 모드로 복원됨."
