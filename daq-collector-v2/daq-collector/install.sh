#!/bin/bash
# Usage: ./install.sh [ap500|ap500l]
set -e

PLATFORM=${1:-ap500}
INSTALL_DIR=/opt/daq
SERVICE_NAME=daq-collector

echo "[install] platform=$PLATFORM"

# 1. 디렉토리 구성
mkdir -p $INSTALL_DIR
cp $PLATFORM/docker-compose.yml $INSTALL_DIR/docker-compose.yml
cp -r $PLATFORM/config $INSTALL_DIR/config

# 2. image tar 로드 (CDN에서 받아온 경우)
if [ -f "daq-collector-${PLATFORM}.tar" ]; then
    echo "[install] loading image..."
    docker load < daq-collector-${PLATFORM}.tar
fi

# 3. systemd 등록
cp daq-collector.service /etc/systemd/system/${SERVICE_NAME}.service
sed -i "s|/opt/daq|$INSTALL_DIR|g" /etc/systemd/system/${SERVICE_NAME}.service
systemctl daemon-reload
systemctl enable $SERVICE_NAME
systemctl start  $SERVICE_NAME

echo "[install] done. status:"
systemctl status $SERVICE_NAME --no-pager
