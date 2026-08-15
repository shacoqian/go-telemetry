package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// Event 一条埋点。dim/val 的业务含义由 kind 定义(见 kinds 表)。
type Event struct {
	TS     int64    `json:"ts,omitempty"` // unix 毫秒；0 = 服务端补当前时间
	Kind   string   `json:"kind"`
	Source string   `json:"source"`
	Chain  string   `json:"chain,omitempty"`
	Dim1   string   `json:"dim1,omitempty"`
	Dim2   string   `json:"dim2,omitempty"`
	Dim3   string   `json:"dim3,omitempty"`
	Dim4   string   `json:"dim4,omitempty"`
	Dim5   string   `json:"dim5,omitempty"`
	Dim6   string   `json:"dim6,omitempty"`
	Val1   *float64 `json:"val1,omitempty"`
	Val2   *float64 `json:"val2,omitempty"`
	Val3   *float64 `json:"val3,omitempty"`
	Val4   *float64 `json:"val4,omitempty"`
	Num1   string   `json:"num1,omitempty"` // 精确大整数(wei 等)，十进制字符串
	Num2   string   `json:"num2,omitempty"`
	Tag    string   `json:"tag,omitempty"`
	Raw    string   `json:"raw,omitempty"`
}

// Insert 批量写入。单事务提交——逐条提交在 SQLite 上会慢一到两个数量级。
func (d *DB) Insert(ctx context.Context, evs []Event) (int, error) {
	if len(evs) == 0 {
		return 0, nil
	}
	tx, err := d.sql.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	st, err := tx.PrepareContext(ctx, `INSERT INTO events
		(ts,kind,source,chain,dim1,dim2,dim3,dim4,dim5,dim6,
		 val1,val2,val3,val4,num1,num2,tag,raw)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return 0, err
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	var n int
	for _, e := range evs {
		if e.Kind == "" {
			continue // kind 是查询的必要维度，缺了这条数据没法用
		}
		if e.TS == 0 {
			e.TS = now
		}
		if _, err := st.ExecContext(ctx, e.TS, e.Kind, e.Source, e.Chain,
			e.Dim1, e.Dim2, e.Dim3, e.Dim4, e.Dim5, e.Dim6,
			e.Val1, e.Val2, e.Val3, e.Val4,
			nullIfEmpty(e.Num1), nullIfEmpty(e.Num2), e.Tag, nullIfEmpty(e.Raw)); err != nil {
			return n, err
		}
		n++
	}
	return n, tx.Commit()
}

// QueryOpt 原始查询与聚合共用的过滤条件。
type QueryOpt struct {
	Kind   string
	Source string
	Chain  string
	Dim1   string
	Dim2   string
	Dim3   string
	Dim4   string
	Tag    string
	Since  int64 // unix 毫秒，0=不限
	Until  int64
	Limit  int
}

func (o QueryOpt) where() (string, []any) {
	var cs []string
	var as []any
	add := func(col, v string) {
		if v != "" {
			cs = append(cs, col+" = ?")
			as = append(as, v)
		}
	}
	add("kind", o.Kind)
	add("source", o.Source)
	add("chain", o.Chain)
	add("dim1", o.Dim1)
	add("dim2", o.Dim2)
	add("dim3", o.Dim3)
	add("dim4", o.Dim4)
	add("tag", o.Tag)
	if o.Since > 0 {
		cs = append(cs, "ts >= ?")
		as = append(as, o.Since)
	}
	if o.Until > 0 {
		cs = append(cs, "ts <= ?")
		as = append(as, o.Until)
	}
	if len(cs) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(cs, " AND "), as
}

// Query 取原始事件，按时间倒序。
func (d *DB) Query(ctx context.Context, o QueryOpt) ([]Event, error) {
	w, args := o.where()
	limit := o.Limit
	if limit <= 0 || limit > 5000 {
		limit = 500
	}
	rows, err := d.sql.QueryContext(ctx,
		`SELECT ts,kind,source,chain,dim1,dim2,dim3,dim4,dim5,dim6,
		        val1,val2,val3,val4,COALESCE(num1,''),COALESCE(num2,''),tag,COALESCE(raw,'')
		 FROM events`+w+` ORDER BY ts DESC LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Event{}
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.TS, &e.Kind, &e.Source, &e.Chain,
			&e.Dim1, &e.Dim2, &e.Dim3, &e.Dim4, &e.Dim5, &e.Dim6,
			&e.Val1, &e.Val2, &e.Val3, &e.Val4,
			&e.Num1, &e.Num2, &e.Tag, &e.Raw); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// AggRow 一个维度组合的统计。
type AggRow struct {
	Group  string  `json:"group"`
	Count  int64   `json:"count"`
	Median float64 `json:"median"`
	P10    float64 `json:"p10"`
	P90    float64 `json:"p90"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
	// NonZero 非零样本数。SameSign 只在它足够大时才有意义，务必一起看。
	NonZero int `json:"nonZero"`
	// SameSign 同号占比：接近 1 = 系统性单向偏，接近 0.5 = 双向抖动。
	// 非零样本少于 minSameSignObs 时为 null —— 样本不够就不该给一个看着
	// 像结论的数字（1 个非零样本必然"全部同号"，恒等于 1.00）。
	SameSign *float64 `json:"sameSign"`
	FirstSec int64    `json:"firstTs"`
	LastSec  int64    `json:"lastTs"`
}

// Aggregate 按指定维度分组统计某个指标列。
//
// 中位与分位在 Go 侧算：SQLite 没有内置 median/percentile，而分组后每组的样本量
// 不大(埋点是稀疏的)，取回来算比塞一堆窗口函数 SQL 更直观也更好改。
//
// SameSign 是判"计价缺陷还是状态滞后"的关键：系统性偏差(税没测出、池选错)
// 恒定单向，同号率接近 1；而状态滞后造成的偏差是双向抖动，同号率接近 0.5。
func (d *DB) Aggregate(ctx context.Context, o QueryOpt, groupBy, valCol string) ([]AggRow, error) {
	if !allowedCol(groupBy, "kind", "source", "chain",
		"dim1", "dim2", "dim3", "dim4", "dim5", "dim6", "tag") {
		return nil, fmt.Errorf("不支持的分组列: %s", groupBy)
	}
	if !allowedCol(valCol, "val1", "val2", "val3", "val4") {
		return nil, fmt.Errorf("不支持的指标列: %s", valCol)
	}
	w, args := o.where()
	if w == "" {
		w = " WHERE " + valCol + " IS NOT NULL"
	} else {
		w += " AND " + valCol + " IS NOT NULL"
	}
	rows, err := d.sql.QueryContext(ctx,
		`SELECT `+groupBy+`, `+valCol+`, ts FROM events`+w+` ORDER BY `+groupBy, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type acc struct {
		vals        []float64
		first, last int64
	}
	m := map[string]*acc{}
	for rows.Next() {
		var g string
		var v sql.NullFloat64
		var ts int64
		if err := rows.Scan(&g, &v, &ts); err != nil {
			return nil, err
		}
		if !v.Valid {
			continue
		}
		a := m[g]
		if a == nil {
			a = &acc{first: ts, last: ts}
			m[g] = a
		}
		a.vals = append(a.vals, v.Float64)
		if ts < a.first {
			a.first = ts
		}
		if ts > a.last {
			a.last = ts
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	out := make([]AggRow, 0, len(m))
	for g, a := range m {
		out = append(out, summarize(g, a.vals, a.first, a.last))
	}
	// 按样本量降序：重复出现的问题比偶发的更值得先看。
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].Count > out[j-1].Count; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	if o.Limit > 0 && len(out) > o.Limit {
		out = out[:o.Limit]
	}
	return out, nil
}

func allowedCol(c string, allowed ...string) bool {
	for _, a := range allowed {
		if c == a {
			return true
		}
	}
	return false
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
