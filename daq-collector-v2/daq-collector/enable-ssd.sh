#!/bin/bash
# enable-ssd.sh
# SSD 기록 모드 활성화
# 사용법: ./enable-ssd.sh [ap500|ap500l] [마운트경로]
# 예시:   ./enable-ssd.sh ap500 /storage
# ============================================================
set -e

PLATFORM=${1:-ap500}
MOUNT=${2:-/storage}
CONFIG="/opt/daq/config/collector.yaml"

echo "[enable-ssd] platform=$PLATFORM, mount=$MOUNT"

# 마운트 경로 존재 확인
if [ ! -d "$MOUNT" ]; then
    echo "[enable-ssd] ERROR: $MOUNT 경로가 없습니다. SSD 마운트 확인하세요."
    exit 1
fi

# 여유 공간 확인 (10GB 이상 필요)
FREE_KB=$(df -k "$MOUNT" | awk 'NR==2{print $4}')
FREE_GB=$((FREE_KB / 1024 / 1024))
echo "[enable-ssd] 여유 공간: ${FREE_GB}GB"
if [ "$FREE_GB" -lt 10 ]; then
    echo "[enable-ssd] WARNING: 여유 공간이 10GB 미만입니다."
fi

# config 수정: enabled: false → enabled: true
sed -i "s/enabled: false/enabled: true/" $CONFIG
sed -i "s|mount: .*|mount: \"$MOUNT\"|" $CONFIG

echo "[enable-ssd] config 수정 완료:"
grep -A2 "^ssd:" $CONFIG

# docker-compose.yml 볼륨 마운트 활성화
COMPOSE="/opt/daq/docker-compose.yml"
# /storage 볼륨이 없으면 추가
if ! grep -q "$MOUNT" $COMPOSE; then
    sed -i "/volumes:/a\\      - $MOUNT:$MOUNT" $COMPOSE
    echo "[enable-ssd] docker-compose.yml 볼륨 추가: $MOUNT"
fi

# 재시작
echo "[enable-ssd] daq-collector 재시작..."
systemctl restart daq-collector
sleep 3
systemctl status daq-collector --no-pager

echo "[enable-ssd] 완료. SSD 기록 활성화됨."
echo "  기록 경로: $MOUNT/{session_id}/lidar|camera|telemetry/"
