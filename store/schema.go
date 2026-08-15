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
// 维度/指标故意用 dim/val 这种无语义列名，由 kind 定义各列含义(通过 /kinds
// 自描述)。代价是查询时要记住映射，换来的是新增埋点零迁移——埋点种类会不断加，
// 而线上改表是有风险动作。
//
// 各列的选用约定(违反会静默出错，务必遵守):
//
//	dim1..dim4  参与聚合的维度，已建索引。**只放低基数字段**(链名、token、
//	            池地址、方向)。tx_hash / order_id 这类高基数字段放 tag 或 raw ——
//	            放进来索引会膨胀到比数据本身还大，而按它分组也没有统计意义。
//	dim5,dim6   同为维度但不建索引，留给"偶尔过滤、不常分组"的字段。
//	val1..val4  聚合指标，REAL(float64)。**禁止存 wei 级金额**：float64 精确整数
//	            上限是 2^53≈9.0e15，而 18 decimals 的一个代币就是 1e18，
//	            实测 27383165756963064290213 存进去会丢 353371 wei。
//	            比值(bps)、耗时、USD 金额这类量级安全，放心用。
//	num1,num2   精确大整数，十进制字符串。存 wei 原值用它 —— 不能聚合，
//	            但排查时看得到准确数字，这正是原始金额的用途。
//	raw         完整上下文 JSON。结构复杂、字段多于上述容量、或只在个案排查时
//	            才看的内容都放这里。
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
	dim5    TEXT    NOT NULL DEFAULT '',   -- 5/6 不建索引：留给低频过滤维度
	dim6    TEXT    NOT NULL DEFAULT '',
	val1    REAL,                          -- 聚合指标，浮点。禁止放 wei 级整数(见下)
	val2    REAL,
	val3    REAL,
	val4    REAL,
	num1    TEXT,                          -- 精确大整数，十进制字符串
	num2    TEXT,
	tag     TEXT    NOT NULL DEFAULT '',
	raw     TEXT                           -- 完整上下文 JSON，排查时用
);

-- 只给 dim1/dim2 建索引：埋点在 500 万行上限内，未建索引的维度全表扫也就几秒，
-- 而每加一个索引都要付出写入变慢与库体积增大的代价。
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
