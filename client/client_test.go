package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// nil 客户端必须完全可用(未配置埋点时业务代码走同一条路径，不该到处判空)。
func TestNilClientIsSafe(t *testing.T) {
	var c *Client
	c.Record(Event{Kind: "k"}) // 不得 panic
	c.RegisterKind("k", nil, nil, "")
	c.Run(context.Background())
	if len(c.Stats()) != 0 {
		t.Error("nil 客户端 Stats 应为空")
	}
	if New(Config{}) != nil {
		t.Error("Endpoint 为空应返回 nil")
	}
}

// 缓冲满时必须丢弃而不是阻塞 —— 这是本客户端最重要的性质：
// 埋点写不出去，绝不能让发单线程卡住。
func TestRecordNeverBlocks(t *testing.T) {
	c := New(Config{Endpoint: "http://127.0.0.1:1", BufSize: 4})
	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ { // 远超缓冲容量，且没有消费者
			c.Record(Event{Kind: "k"})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Record 阻塞了，业务线程会被埋点拖死")
	}
	if d := c.Stats()["dropped"]; d == 0 {
		t.Error("缓冲满时应计入 dropped")
	}
}

// 上报端点不可用时不得重试堆积，也不得影响调用方。
func TestEndpointDownIsHarmless(t *testing.T) {
	c := New(Config{Endpoint: "http://127.0.0.1:1", FlushTime: 50 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	go c.Run(ctx)
	for i := 0; i < 10; i++ {
		c.Record(Event{Kind: "k"})
	}
	<-ctx.Done()
	time.Sleep(100 * time.Millisecond)
	if f := c.Stats()["failed"]; f == 0 {
		t.Error("端点不可用应计入 failed")
	}
}

// 正常路径：批量投递、字段补全(source/ts)。
func TestBatchDelivery(t *testing.T) {
	var got atomic.Int64
	var sawSource atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var evs []Event
		_ = json.NewDecoder(r.Body).Decode(&evs)
		for _, e := range evs {
			if e.Source == "unit-test" && e.TS > 0 {
				sawSource.Store(true)
			}
		}
		got.Add(int64(len(evs)))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := New(Config{Endpoint: srv.URL, Source: "unit-test", FlushTime: 50 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	go c.Run(ctx)
	for i := 0; i < 25; i++ {
		c.Record(Event{Kind: "quote_deviation", Chain: "BSC", Val1: F(-4385)})
	}
	time.Sleep(300 * time.Millisecond)
	cancel()
	time.Sleep(100 * time.Millisecond)

	if n := got.Load(); n != 25 {
		t.Errorf("服务端应收到 25 条，实际 %d", n)
	}
	if !sawSource.Load() {
		t.Error("source/ts 应由客户端补全")
	}
}

// ctx 取消时要把缓冲里剩余的尽力发完，否则每次重启都丢一批。
func TestFlushOnShutdown(t *testing.T) {
	var got atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var evs []Event
		_ = json.NewDecoder(r.Body).Decode(&evs)
		got.Add(int64(len(evs)))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// FlushTime 故意设得很长，确保退出前那批不是被定时器发出去的
	c := New(Config{Endpoint: srv.URL, Source: "t", FlushTime: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	for i := 0; i < 7; i++ {
		c.Record(Event{Kind: "k"})
	}
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done

	if n := got.Load(); n != 7 {
		t.Errorf("退出前应把缓冲发完(7 条)，实际 %d", n)
	}
}
