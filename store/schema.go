// Package store 是埋点的持久层：SQLite 单文件，零运维。
//
// 为什么是 SQLite 而不是 KV：埋点的查询清一色是「按维度分组求统计」
// (GROUP BY token,pool → count/median/分位)，KV 得自己全扫加内存聚合，
// 每加一个查询维度就重写一遍扫描。写入量(线上实测约 500 条/17 小时)
// 对 SQLite 毫无压力。
package store

import (
	"context"
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite" // 纯 Go 实现，不需要 cgo
)

// schema 通用事件表：与业务解耦，加新埋点不改表结构。
//
// 维度/指标故意用 dim1..dim4 / val1..val4 这种无语义列名，由 kind 定义各列含义
// (通过 /kinds 自描述)。代价是查询时要记住映射，换来的是新增埋点零迁移——
// 埋点种类会不断加，而线上改表是有风险动作。
const schema = `
CREATE TABLE IF NOT EXISTS events (
	id      INTEGER PRIMARY KEY AUTOINCREMENT,
	ts      INTEGER NOT NULL,          -- unix 毫秒
	kind    TEXT    NOT NULL,          -- 埋点种类，如 quote_deviation
	source  TEXT    NOT NULL,          -- 上报方，如 go-bridge / goswapevm
	chain   TEXT    NOT NULL DEFAULT '',
	dim1    TEXT    NOT NULL DEFAULT '',
	dim2    TEXT    NOT NULL DEFAULT '',
	dim3    TEXT    NOT NULL DEFAULT '',
	dim4    TEXT    NOT NULL DEFAULT '',
	val1    REAL,
	val2    REAL,
	val3    REAL,
	val4    REAL,
	tag     TEXT    NOT NULL DEFAULT '',
	raw     TEXT                        -- 完整上下文 JSON，排查时用
);

-- 时间窗查询(最常用)
CREATE INDEX IF NOT EXISTS idx_kind_ts       ON events(kind, ts);
-- 按主维度聚合(哪个 token/池在持续偏)
CREATE INDEX IF NOT EXISTS idx_kind_dim1_ts  ON events(kind, dim1, ts);
CREATE INDEX IF NOT EXISTS idx_kind_dim2_ts  ON events(kind, dim2, ts);
CREATE INDEX IF NOT EXISTS idx_kind_chain_ts ON events(kind, chain, ts);
-- retention 清理走它
CREATE INDEX IF NOT EXISTS idx_ts            ON events(ts);

-- kind 自描述：各 dim/val 列的业务含义，避免查询时靠记忆
CREATE TABLE IF NOT EXISTS kinds (
	kind    TEXT PRIMARY KEY,
	source  TEXT NOT NULL DEFAULT '',
	dims    TEXT NOT NULL DEFAULT '',  -- JSON: {"dim1":"token","dim2":"pool",...}
	vals    TEXT NOT NULL DEFAULT '',  -- JSON: {"val1":"dev_bps",...}
	note    TEXT NOT NULL DEFAULT '',
	updated INTEGER NOT NULL
);
`

// Open 打开(或创建)数据库并建表。
func Open(path string) (*DB, error) {
	// WAL：写入与查询互不阻塞；busy_timeout：并发写入时等待而非直接报错；
	// synchronous=NORMAL：埋点数据丢几条无所谓，不值得为它每次 fsync。
	//
	// auto_vacuum=INCREMENTAL 必须在**建表前**生效：SQLite 删行只把页标记为空闲、
	// 文件不缩小，而建库之后再改 auto_vacuum 需要整库 VACUUM(锁死且要双倍磁盘)。
	// 开了它之后由 retention 定期 incremental_vacuum 归还磁盘。
	dsn := path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)" +
		"&_pragma=synchronous(NORMAL)&_pragma=auto_vacuum(INCREMENTAL)"
	sdb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	// SQLite 单写者：连接数放大只会加剧锁竞争，不会提升写入吞吐。
	sdb.SetMaxOpenConns(4)
	if _, err := sdb.ExecContext(context.Background(), schema); err != nil {
		sdb.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	return &DB{sql: sdb, path: path}, nil
}

type DB struct {
	sql  *sql.DB
	path string
}

func (d *DB) Close() error { return d.sql.Close() }
func (d *DB) Path() string { return d.path }
func (d *DB) SQL() *sql.DB { return d.sql }
