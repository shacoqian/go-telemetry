package store

import (
	"context"
	"fmt"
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
	if s := got["systematic"].SameSign; s == nil || *s != 1.0 {
		t.Errorf("单向偏差同号率应为 1.00，实际 %v", s)
	}
	if j := got["jitter"].SameSign; j == nil || *j != 0.5 {
		t.Errorf("双向抖动同号率应为 0.50，实际 %v", j)
	}
	if c := got["systematic"].Count; c != 4 {
		t.Errorf("样本数应为 4，实际 %d", c)
	}
}

// 大整数必须走 num 列(十进制字符串)而非 val：float64 精确整数上限 2^53≈9.0e15，
// 而 18 decimals 的一个代币就是 1e18。线上真实值 27383165756963064290213
// 存进 REAL 会丢 353371 wei —— 埋点是拿来排查的，数字不准就失去意义。
func TestBigIntegerPrecision(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	const exact = "27383165756963064290213"

	bad := 2.7383165756963064e22 // 同一个值经 float64
	if _, err := db.Insert(ctx, []Event{{
		Kind: "k", Source: "t", Dim1: "wom", Num1: exact, Val1: &bad,
	}}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	evs, err := db.Query(ctx, QueryOpt{Kind: "k"})
	if err != nil || len(evs) != 1 {
		t.Fatalf("query: %v, %d 条", err, len(evs))
	}
	if evs[0].Num1 != exact {
		t.Errorf("num1 应原样返回 %s，实际 %s", exact, evs[0].Num1)
	}
	// 反证：同一个值走 val 会丢精度，这正是不许用 val 存金额的原因
	if got := fmt.Sprintf("%.0f", *evs[0].Val1); got == exact {
		t.Errorf("val 竟然没丢精度？用例前提不成立")
	}
}

// 扩展的 dim5/dim6 要能写入、过滤、聚合。
func TestExtraDims(t *testing.T) {
	db := openTmp(t)
	ctx := context.Background()
	v := 1.0
	if _, err := db.Insert(ctx, []Event{
		{Kind: "k", Source: "t", Dim5: "a", Dim6: "x", Val1: &v},
		{Kind: "k", Source: "t", Dim5: "a", Dim6: "y", Val1: &v},
		{Kind: "k", Source: "t", Dim5: "b", Dim6: "x", Val1: &v},
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	rows, err := db.Aggregate(ctx, QueryOpt{Kind: "k"}, "dim5", "val1")
	if err != nil {
		t.Fatalf("aggregate by dim5: %v", err)
	}
	got := map[string]int64{}
	for _, r := range rows {
		got[r.Group] = r.Count
	}
	if got["a"] != 2 || got["b"] != 1 {
		t.Errorf("按 dim5 聚合应为 a=2,b=1，实际 %v", got)
	}
}

// 非零样本不足时不得给出同号率 —— 1 个非零样本必然"全部同号"，恒等于 1.00，
// 那反映的是"只有一个非零样本"，不是系统性单向偏。
//
// 线上真实形态:某 token 13 个样本里 12 个零偏差、1 个 -142bps，旧实现给出
// sameSign=1.00，看着像"确定性成因、能修"，实则毫无统计意义。而线上 91.5%
// 的样本都是零偏差，几乎每个 token 都会踩到。
func TestSameSign_RequiresEnoughNonZeroSamples(t *testing.T) {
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
	// 线上那个形态：大量零 + 单个大偏差
	mk("one_outlier", 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -142.02)
	mk("two_nonzero", 0, 0, 0, -10, -12)
	mk("three_nonzero", 0, 0, -10, -12, -11)

	rows, err := db.Aggregate(ctx, QueryOpt{Kind: "k"}, "dim1", "val1")
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	got := map[string]AggRow{}
	for _, r := range rows {
		got[r.Group] = r
	}

	if r := got["one_outlier"]; r.SameSign != nil {
		t.Errorf("1 个非零样本不应给同号率，实际 %.2f", *r.SameSign)
	} else if r.NonZero != 1 {
		t.Errorf("nonZero 应为 1，实际 %d", r.NonZero)
	}
	if r := got["two_nonzero"]; r.SameSign != nil {
		t.Errorf("2 个非零样本仍不足（1/2 概率是巧合），不应给同号率")
	}
	if r := got["three_nonzero"]; r.SameSign == nil || *r.SameSign != 1.0 {
		t.Errorf("3 个非零且同向应给出 1.00，实际 %v", r.SameSign)
	} else if r.NonZero != 3 {
		t.Errorf("nonZero 应为 3，实际 %d", r.NonZero)
	}
	// 样本量(count)与非零样本数是两回事，别混
	if c := got["one_outlier"].Count; c != 13 {
		t.Errorf("count 应仍是全部样本数 13，实际 %d", c)
	}
}
