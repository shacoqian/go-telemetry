package store

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"
)

// Retention 三道闸，任一触发即删最老的数据。
//
// 为什么要三道而不是只按时间：埋点的写入速率不可预测(接一个新 kind、某条链
// 突然刷屏、上报方 bug 循环打点)，只按天数留会在突发时把磁盘写满。
// 磁盘一满，同机的 go-bridge / 边车会跟着出问题 —— 埋点服务绝不能拖累业务。
type Retention struct {
	MaxAge   time.Duration // 超过此时长的事件删除
	MaxRows  int64         // 总行数上限，超出则按 ts 升序删最老的
	MaxBytes int64         // 数据库文件大小上限(含 WAL)，超出则按比例削
	Interval time.Duration // 检查周期
}

func DefaultRetention() Retention {
	return Retention{
		MaxAge:   14 * 24 * time.Hour,
		MaxRows:  5_000_000,
		MaxBytes: 2 << 30, // 2 GiB
		Interval: 30 * time.Minute,
	}
}

// RunRetention 常驻清理，直到 ctx 取消。启动时先跑一次，
// 避免"服务重启后要等一个周期才清理"——重启往往正是因为磁盘出了问题。
func (d *DB) RunRetention(ctx context.Context, r Retention) {
	if r.Interval <= 0 {
		r.Interval = 30 * time.Minute
	}
	d.cleanup(ctx, r)

	t := time.NewTicker(r.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			d.cleanup(ctx, r)
		}
	}
}

func (d *DB) cleanup(ctx context.Context, r Retention) {
	var byAge, byRows, byBytes int64

	if r.MaxAge > 0 {
		cut := time.Now().Add(-r.MaxAge).UnixMilli()
		byAge = d.deleteWhere(ctx, "ts < ?", cut)
	}
	if r.MaxRows > 0 {
		if n := d.count(ctx); n > r.MaxRows {
			byRows = d.deleteOldest(ctx, n-r.MaxRows)
		}
	}
	// 大小闸放最后：前两道削完再看还超不超，避免重复删。
	if r.MaxBytes > 0 {
		if sz := d.diskBytes(); sz > r.MaxBytes {
			// 按超出比例估算要删的行数，宁可多删一成，免得每轮都贴着上限反复触发。
			n := d.count(ctx)
			if n > 0 {
				over := float64(sz-r.MaxBytes) / float64(sz)
				byBytes = d.deleteOldest(ctx, int64(float64(n)*over*1.1)+1)
			}
		}
	}

	total := byAge + byRows + byBytes
	if total > 0 {
		// 删完立刻归还磁盘：只标记空闲页而不回收，等于没清理。
		if _, err := d.sql.ExecContext(ctx, "PRAGMA incremental_vacuum"); err != nil {
			slog.Warn("telemetry: incremental_vacuum 失败", "err", err)
		}
		slog.Info("telemetry: retention 清理",
			"byAge", byAge, "byRows", byRows, "byBytes", byBytes,
			"remain", d.count(ctx), "diskMB", d.diskBytes()>>20)
	}
}

func (d *DB) deleteWhere(ctx context.Context, where string, args ...any) int64 {
	res, err := d.sql.ExecContext(ctx, "DELETE FROM events WHERE "+where, args...)
	if err != nil {
		slog.Warn("telemetry: 清理失败", "where", where, "err", err)
		return 0
	}
	n, _ := res.RowsAffected()
	return n
}

// deleteOldest 删最老的 n 行。用子查询按 ts 取 id，避免 DELETE ... ORDER BY
// (SQLite 默认编译不带 SQLITE_ENABLE_UPDATE_DELETE_LIMIT，那语法用不了)。
func (d *DB) deleteOldest(ctx context.Context, n int64) int64 {
	if n <= 0 {
		return 0
	}
	return d.deleteWhere(ctx,
		"id IN (SELECT id FROM events ORDER BY ts ASC LIMIT ?)", n)
}

func (d *DB) count(ctx context.Context) int64 {
	var n int64
	if err := d.sql.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&n); err != nil {
		return 0
	}
	return n
}

// diskBytes 主库 + WAL + shm 的总占用。只看主库会低估——WAL 在大量写入后
// 可能比主库还大。
func (d *DB) diskBytes() int64 {
	var total int64
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if fi, err := os.Stat(d.path + suffix); err == nil {
			total += fi.Size()
		}
	}
	return total
}

// Stats 供 /health 暴露，便于在磁盘出问题前看见趋势。
func (d *DB) Stats(ctx context.Context) map[string]any {
	var oldest, newest int64
	_ = d.sql.QueryRowContext(ctx, "SELECT COALESCE(MIN(ts),0), COALESCE(MAX(ts),0) FROM events").Scan(&oldest, &newest)
	m := map[string]any{
		"rows":   d.count(ctx),
		"diskMB": d.diskBytes() >> 20,
		"path":   d.path,
	}
	if oldest > 0 {
		m["oldest"] = time.UnixMilli(oldest).Format(time.RFC3339)
		m["newest"] = time.UnixMilli(newest).Format(time.RFC3339)
		m["spanHours"] = fmt.Sprintf("%.1f", float64(newest-oldest)/float64(time.Hour/time.Millisecond))
	}
	return m
}
