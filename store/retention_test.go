package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func openTmp(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func seed(t *testing.T, db *DB, n int, ageHours int) {
	t.Helper()
	ts := time.Now().Add(-time.Duration(ageHours) * time.Hour).UnixMilli()
	evs := make([]Event, 0, n)
	v := 1.0
	for i := 0; i < n; i++ {
		evs = append(evs, Event{TS: ts + int64(i), Kind: "k", Source: "t", Dim1: "d", Val1: &v})
	}
	if _, err := db.Insert(context.Background(), evs); err != nil {
		t.Fatalf("insert: %v", err)
	}
}

// 时长闸：超过 MaxAge 的删掉，新的留下。
func TestRetention_ByAge(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	seed(t, db, 50, 3) // 3 小时前
	seed(t, db, 10, 0) // 刚刚

	db.cleanup(ctx, Retention{MaxAge: time.Hour})
	if got := db.count(ctx); got != 10 {
		t.Fatalf("按时长清理后应剩 10 行，实际 %d", got)
	}
}

// 行数闸：即使都在保留期内，也要削到上限 —— 写入速率不可预测，
// 只按时长留会在突发时把磁盘写满。
func TestRetention_ByRows(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	seed(t, db, 100, 0)

	db.cleanup(ctx, Retention{MaxAge: 24 * time.Hour, MaxRows: 30})
	if got := db.count(ctx); got != 30 {
		t.Fatalf("按行数清理后应剩 30 行，实际 %d", got)
	}
}

// 删的必须是最老的：留下的应该是时间最新的那批。
func TestRetention_DeletesOldestFirst(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	seed(t, db, 20, 5) // 老
	seed(t, db, 20, 0) // 新
	cut := time.Now().Add(-time.Hour).UnixMilli()

	db.cleanup(ctx, Retention{MaxAge: 24 * time.Hour, MaxRows: 20})

	var oldest int64
	if err := db.sql.QueryRowContext(ctx, "SELECT MIN(ts) FROM events").Scan(&oldest); err != nil {
		t.Fatalf("query: %v", err)
	}
	if oldest < cut {
		t.Fatalf("留下的应是最新的 20 条，但最老一条 ts=%d 早于 %d", oldest, cut)
	}
}

// 三道闸都关掉时不得误删 —— 配置为 0 表示"不限制"。
func TestRetention_DisabledKeepsAll(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	seed(t, db, 30, 100)

	db.cleanup(ctx, Retention{})
	if got := db.count(ctx); got != 30 {
		t.Fatalf("未配置任何闸时不应删除，实际剩 %d", got)
	}
}

// 空库上跑清理不得报错或误判(服务刚启动时就会走这条路径)。
func TestRetention_EmptyDB(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	db.cleanup(ctx, DefaultRetention())
	if got := db.count(ctx); got != 0 {
		t.Fatalf("空库清理后应仍为 0，实际 %d", got)
	}
	if s := db.Stats(ctx); s["rows"].(int64) != 0 {
		t.Fatalf("空库 Stats 应报 0 行")
	}
}

// 聚合的同号率要能区分「系统性单向偏」与「双向抖动」——
// 这是判定"计价缺陷 vs 状态滞后"的依据，算错会把两类问题混为一谈。
func TestAggregate_SameSign(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	mk := func(dim string, vals ...float64) {
		evs := make([]Event, 0, len(vals))
		for i := range vals {
			v := vals[i]
			evs = append(evs, Event{Kind: "k", Source: "t", Dim1: dim, Val1: &v})
		}
		if _, err := db.Insert(ctx, evs); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	mk("systematic", -100, -102, -98, -101) // 恒定单向
	mk("jitter", -50, 48, -49, 51)          // 双向抖动

	rows, err := db.Aggregate(ctx, QueryOpt{Kind: "k"}, "dim1", "val1")
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	got := map[string]AggRow{}
	for _, r := range rows {
		got[r.Group] = r
	}
	if s := got["systematic"].SameSign; s != 1.0 {
		t.Errorf("单向偏差同号率应为 1.00，实际 %.2f", s)
	}
	if j := got["jitter"].SameSign; j != 0.5 {
		t.Errorf("双向抖动同号率应为 0.50，实际 %.2f", j)
	}
	if c := got["systematic"].Count; c != 4 {
		t.Errorf("样本数应为 4，实际 %d", c)
	}
}
