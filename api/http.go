// Package api 是埋点服务的 HTTP 面。
//
// 设计底线：本服务不参与任何业务决策，挂了不影响任何链路。
// 因此 /ingest 只负责收下并落盘，不做业务校验、不回压上报方。
package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/shacoqian/go-telemetry/store"
)

type Handler struct {
	db *store.DB
}

func New(db *store.DB) *Handler { return &Handler{db: db} }

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /ingest", h.ingest)
	mux.HandleFunc("GET /query", h.query)
	mux.HandleFunc("GET /aggregate", h.aggregate)
	mux.HandleFunc("GET /kinds", h.listKinds)
	mux.HandleFunc("POST /kinds", h.putKind)
	mux.HandleFunc("GET /health", h.health)
}

// ingest 接收一批事件。既接受数组也接受单条，省得上报方分两种写法。
func (h *Handler) ingest(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body: " + err.Error()})
		return
	}
	// 数组和单条都收：上报方图省事直接发一个对象是很常见的，
	// 为此让调用方分两种写法不值得。
	var evs []store.Event
	if err := json.Unmarshal(body, &evs); err != nil {
		var one store.Event
		if err2 := json.Unmarshal(body, &one); err2 != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json: " + err.Error()})
			return
		}
		evs = []store.Event{one}
	}
	n, err := h.db.Insert(r.Context(), evs)
	if err != nil {
		// 写失败也返回 200 语义之外的错误码，但上报方约定是"失败即丢弃、不重试"，
		// 埋点不该反压业务。
		writeJSON(w, http.StatusInternalServerError, map[string]any{"accepted": n, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"accepted": n})
}

func (h *Handler) query(w http.ResponseWriter, r *http.Request) {
	evs, err := h.db.Query(r.Context(), optFrom(r))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(evs), "events": evs})
}

// aggregate GET /aggregate?kind=&group=dim1&val=val1&since=...
//
// group/val 用列名而非业务名：列的业务含义由 kind 定义，查 /kinds 可得映射。
func (h *Handler) aggregate(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	group := q.Get("group")
	if group == "" {
		group = "dim1"
	}
	val := q.Get("val")
	if val == "" {
		val = "val1"
	}
	rows, err := h.db.Aggregate(r.Context(), optFrom(r), group, val)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"group": group, "val": val, "count": len(rows), "rows": rows,
	})
}

func (h *Handler) listKinds(w http.ResponseWriter, r *http.Request) {
	ks, err := h.db.ListKinds(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"kinds": ks})
}

// putKind 注册/更新一个 kind 的自描述。接入方启动时调一次即可，
// 免得日后看着 dim1/dim2 猜含义。
func (h *Handler) putKind(w http.ResponseWriter, r *http.Request) {
	var k store.Kind
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&k); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json: " + err.Error()})
		return
	}
	if k.Kind == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "kind 必填"})
		return
	}
	if err := h.db.PutKind(r.Context(), k); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	s := h.db.Stats(r.Context())
	s["status"] = "ok"
	writeJSON(w, http.StatusOK, s)
}

func optFrom(r *http.Request) store.QueryOpt {
	q := r.URL.Query()
	o := store.QueryOpt{
		Kind: q.Get("kind"), Source: q.Get("source"), Chain: q.Get("chain"),
		Dim1: q.Get("dim1"), Dim2: q.Get("dim2"), Tag: q.Get("tag"),
	}
	if n, err := strconv.Atoi(q.Get("limit")); err == nil {
		o.Limit = n
	}
	o.Since = parseTime(q.Get("since"))
	o.Until = parseTime(q.Get("until"))
	return o
}

// parseTime 接受 unix 毫秒、RFC3339，或 "24h"/"7d" 这种相对时长
// (相对时长最常用：排查时想的是"最近一天"，而不是某个具体时间戳)。
func parseTime(s string) int64 {
	if s == "" {
		return 0
	}
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return ms
	}
	if d, err := time.ParseDuration(s); err == nil {
		return time.Now().Add(-d).UnixMilli()
	}
	// "7d" 这类 Go 不认的单位，手工换算
	if len(s) > 1 && s[len(s)-1] == 'd' {
		if n, err := strconv.Atoi(s[:len(s)-1]); err == nil {
			return time.Now().AddDate(0, 0, -n).UnixMilli()
		}
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UnixMilli()
	}
	return 0
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
