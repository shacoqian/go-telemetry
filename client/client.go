// Package client 是接入方用的埋点客户端。
//
// 唯一的硬要求：**绝不拖累业务**。
//   - Record 永不阻塞：缓冲满了直接丢，宁可少几条埋点，也不能让发单线程等 IO
//   - 上报失败即丢弃，不重试、不堆积 —— 埋点服务挂了业务照常跑
//   - 批量 + 定时 flush，避免每条一次 HTTP
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"
)

// Event 与服务端 store.Event 对应。dim/val 的含义由 kind 定义。
//
// 选列约定(违反会静默出错):
//   - Dim1..Dim4 参与聚合、已建索引，只放低基数字段；tx_hash 这类放 Tag/Raw
//   - Val* 是 float64，**不要放 wei 级金额**(超 2^53 丢精度)，放 Num* 或 Raw
//   - Num* 是十进制字符串，精确但不能聚合 —— 原始金额正是这个用途
type Event struct {
	TS     int64    `json:"ts,omitempty"`
	Kind   string   `json:"kind"`
	Source string   `json:"source,omitempty"`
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

type Config struct {
	Endpoint  string        // 如 http://127.0.0.1:4001
	Source    string        // 上报方标识，如 go-bridge
	BufSize   int           // 内存缓冲条数，默认 4096
	BatchSize int           // 每批最多条数，默认 200
	FlushTime time.Duration // 攒不满也要发的间隔，默认 3s
	Timeout   time.Duration // 单次上报超时，默认 5s
}

type Client struct {
	cfg     Config
	ch      chan Event
	hc      *http.Client
	dropped atomic.Uint64
	sent    atomic.Uint64
	failed  atomic.Uint64
}

// New 创建客户端。Endpoint 为空时返回 nil —— 调用方对 nil 安全(见 Record)，
// 这样"没配置埋点"和"配置了"在业务代码里是同一条路径，不必到处判空。
func New(cfg Config) *Client {
	if cfg.Endpoint == "" {
		return nil
	}
	if cfg.BufSize <= 0 {
		cfg.BufSize = 4096
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 200
	}
	if cfg.FlushTime <= 0 {
		cfg.FlushTime = 3 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	return &Client{
		cfg: cfg,
		ch:  make(chan Event, cfg.BufSize),
		hc:  &http.Client{Timeout: cfg.Timeout},
	}
}

// Record 投递一条埋点。非阻塞：缓冲满即丢弃并计数。
// c 为 nil 时静默返回，调用方无需判空。
func (c *Client) Record(e Event) {
	if c == nil {
		return
	}
	if e.Source == "" {
		e.Source = c.cfg.Source
	}
	if e.TS == 0 {
		e.TS = time.Now().UnixMilli()
	}
	select {
	case c.ch <- e:
	default:
		c.dropped.Add(1) // 丢弃优于阻塞业务
	}
}

// Run 常驻上报，直到 ctx 取消(取消时把缓冲里剩余的尽力发完)。
func (c *Client) Run(ctx context.Context) {
	if c == nil {
		return
	}
	t := time.NewTicker(c.cfg.FlushTime)
	defer t.Stop()
	buf := make([]Event, 0, c.cfg.BatchSize)

	flush := func() {
		if len(buf) == 0 {
			return
		}
		c.post(buf)
		buf = buf[:0]
	}
	for {
		select {
		case <-ctx.Done():
			// 退出前把已在缓冲里的取干净，尽力发出
			for {
				select {
				case e := <-c.ch:
					buf = append(buf, e)
					if len(buf) >= c.cfg.BatchSize {
						flush()
					}
				default:
					flush()
					return
				}
			}
		case e := <-c.ch:
			buf = append(buf, e)
			if len(buf) >= c.cfg.BatchSize {
				flush()
			}
		case <-t.C:
			flush()
		}
	}
}

func (c *Client) post(evs []Event) {
	body, err := json.Marshal(evs)
	if err != nil {
		c.failed.Add(uint64(len(evs)))
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint+"/ingest", bytes.NewReader(body))
	if err != nil {
		c.failed.Add(uint64(len(evs)))
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.hc.Do(req)
	if err != nil {
		// 埋点服务不可用是常态之一(重启/维护)，静默丢弃即可，不重试不堆积
		c.failed.Add(uint64(len(evs)))
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		c.failed.Add(uint64(len(evs)))
		return
	}
	c.sent.Add(uint64(len(evs)))
}

// Stats 供接入方自查：dropped 持续增长说明缓冲太小或埋点打得太密。
func (c *Client) Stats() map[string]uint64 {
	if c == nil {
		return map[string]uint64{}
	}
	return map[string]uint64{
		"sent": c.sent.Load(), "failed": c.failed.Load(),
		"dropped": c.dropped.Load(), "pending": uint64(len(c.ch)),
	}
}

// RegisterKind 上报 kind 的自描述(dim/val 各列的业务含义)。
// 接入方启动时调一次，失败不影响埋点本身。
func (c *Client) RegisterKind(kind string, dims, vals map[string]string, note string) {
	if c == nil {
		return
	}
	body, err := json.Marshal(map[string]any{
		"kind": kind, "source": c.cfg.Source, "dims": dims, "vals": vals, "note": note,
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint+"/kinds", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if resp, err := c.hc.Do(req); err == nil {
		resp.Body.Close()
	}
}

// F 便捷构造 *float64。
func F(v float64) *float64 { return &v }
