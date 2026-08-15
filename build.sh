#!/bin/sh
#
# 就地部署：拉源码 → 构建 → copy 运行所需文件到当前目录
#
# 源码路径可用 SRC_DIR 覆盖：
#   SRC_DIR=/root/chain-bridge/go-telemetry ./build.sh
#
SRC_DIR="${SRC_DIR:-/home/chain-bridge/go-telemetry}"
WORK_DIR=$(pwd)

# 先校验源码目录：cd 失败若被忽略，会静默沿用运行目录里的旧副本，
# 表现为"部署完还是旧版本"，很难看出来。
if [ ! -d "$SRC_DIR" ]; then
    echo "错误：源码目录不存在: $SRC_DIR" >&2
    echo "  先 clone: git clone <repo> $SRC_DIR" >&2
    echo "  或指定路径: SRC_DIR=/your/path ./build.sh" >&2
    exit 1
fi

set -e
cd "$SRC_DIR"
git checkout main
git pull
go build -o telemetry ./cmd/telemetry

rm -f "$WORK_DIR/telemetry"
cp telemetry "$WORK_DIR/"
cp app.sh    "$WORK_DIR/"   # 运维脚本随包同步,杜绝运行目录旧副本

echo "构建完成，运行目录已更新"
echo "  源码: $SRC_DIR ($(git rev-parse --short HEAD))"
echo "  运行: $WORK_DIR"
