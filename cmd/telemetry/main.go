// telemetry 是公共埋点服务：各项目把排查用的观测数据打过来，这里落盘 + 聚合查询。
//
// 定位：只收集与查询，不参与任何业务决策。它挂了、慢了、磁盘满了，都不该影响
// 任何业务链路 —— 接入方一律"打了就走，失败即丢"。
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/shacoqian/go-telemetry/api"
	"github.com/shacoqian/go-telemetry/store"
)

func main() {
	var (
		listen   = flag.String("listen", ":4001", "HTTP 监听地址")
		dbPath   = flag.String("db", "data/telemetry.db", "SQLite 文件路径")
		maxAge   = flag.Duration("max-age", 14*24*time.Hour, "数据保留时长")
		maxRows  = flag.Int64("max-rows", 5_000_000, "总行数上限")
		maxMB    = flag.Int64("max-mb", 2048, "数据库文件大小上限(MiB，含 WAL)")
		interval = flag.Duration("retention-interval", 30*time.Minute, "清理检查周期")
	)
	flag.Parse()

	if err := os.MkdirAll(filepath.Dir(*dbPath), 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "创建数据目录失败:", err)
		os.Exit(1)
	}
	db, err := store.Open(*dbPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "打开数据库失败:", err)
		os.Exit(1)
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ret := store.Retention{
		MaxAge: *maxAge, MaxRows: *maxRows,
		MaxBytes: *maxMB << 20, Interval: *interval,
	}
	go db.RunRetention(ctx, ret)

	mux := http.NewServeMux()
	api.New(db).Register(mux)
	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		sh, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sh)
	}()

	fmt.Printf("telemetry 就绪：监听 %s  库 %s\n", *listen, *dbPath)
	fmt.Printf("  保留策略：%v / %d 行 / %d MiB，每 %v 检查\n", *maxAge, *maxRows, *maxMB, *interval)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fmt.Fprintln(os.Stderr, "服务退出:", err)
		os.Exit(1)
	}
	fmt.Println("已停止")
}
