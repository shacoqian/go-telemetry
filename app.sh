#!/bin/bash
#
# go-telemetry 进程管理（在运行目录执行）
#
LOG_FILE="telemetry.out"
PID_FILE="telemetry.pid"

# 运行参数（环境变量覆盖，不必改脚本）
#
# 保留策略是三道闸，任一触发即删最老数据。埋点写入速率不可预测，
# 只按天数留会在突发时把磁盘写满，而磁盘一满同机的 go-bridge/边车会跟着出问题。
TEL_LISTEN="${TEL_LISTEN:-:3014}"
TEL_DB="${TEL_DB:-data/telemetry.db}"
TEL_MAX_AGE="${TEL_MAX_AGE:-336h}"      # 14 天
TEL_MAX_ROWS="${TEL_MAX_ROWS:-5000000}"
TEL_MAX_MB="${TEL_MAX_MB:-2048}"
TEL_RETENTION_INTERVAL="${TEL_RETENTION_INTERVAL:-30m}"

stop_app() {
    if [ -f "$PID_FILE" ]; then
        PID=$(cat "$PID_FILE")
        if kill -0 "$PID" 2>/dev/null; then
            kill -TERM "$PID"
            sleep 2
            if kill -0 "$PID" 2>/dev/null; then
                kill -9 "$PID"
            fi
        fi
        rm -f "$PID_FILE"
    fi
    pkill -9 -f "./telemetry -listen" 2>/dev/null || true
}

start_app() {
    nohup ./telemetry \
        -listen="$TEL_LISTEN" \
        -db="$TEL_DB" \
        -max-age="$TEL_MAX_AGE" \
        -max-rows="$TEL_MAX_ROWS" \
        -max-mb="$TEL_MAX_MB" \
        -retention-interval="$TEL_RETENTION_INTERVAL" \
        > "$LOG_FILE" 2>&1 &
    echo $! > "$PID_FILE"
    echo "已启动，PID: $(cat $PID_FILE)  监听 $TEL_LISTEN"
    echo "  保留：$TEL_MAX_AGE / $TEL_MAX_ROWS 行 / $TEL_MAX_MB MiB"
}

case "${1:-start}" in
    start)   echo "停止旧进程..."; stop_app; sleep 1; echo "启动新进程..."; start_app ;;
    stop)    echo "停止进程..."; stop_app; echo "已停止" ;;
    restart) $0 stop; sleep 1; $0 start ;;
    status)
        if [ -f "$PID_FILE" ] && kill -0 "$(cat $PID_FILE)" 2>/dev/null; then
            echo "运行中 (PID: $(cat $PID_FILE))"
            curl -s -m 3 "http://127.0.0.1${TEL_LISTEN}/health" 2>/dev/null || tail -3 "$LOG_FILE"
            echo ""
            N=$(grep -c "retention 清理" "$LOG_FILE" 2>/dev/null) || N=0
            echo "retention 清理次数: $N"
        else
            echo "未运行"
        fi
        ;;
    logs)  tail -f "$LOG_FILE" ;;
    kinds) curl -s "http://127.0.0.1${TEL_LISTEN}/kinds" ;;
    *)
        echo "用法: $0 {start|stop|restart|status|logs|kinds}"
        echo ""
        echo "查询接口 (默认 :3014):"
        echo "  /health                                    行数、磁盘占用、时间跨度"
        echo "  /kinds                                     已注册埋点种类及各列含义"
        echo "  /query?kind=&chain=&dim1=&since=24h        原始事件"
        echo "  /aggregate?kind=&group=dim1&val=val1       按维度聚合(count/中位/分位/同号率)"
        echo ""
        echo "环境变量: TEL_LISTEN TEL_DB TEL_MAX_AGE TEL_MAX_ROWS TEL_MAX_MB TEL_RETENTION_INTERVAL"
        ;;
esac
