# go-telemetry

公共埋点服务。各项目把排查用的观测数据打过来，这里落盘 + 聚合查询。

**定位：只收集与查询，不参与任何业务决策。** 它挂了、慢了、磁盘满了，都不该
影响任何业务链路 —— 接入方一律「打了就走，失败即丢」。

## 为什么单独一个服务

埋点数据低价值、高频、可丢弃，不该塞进订单库(污染主库、影响业务查询)。
用 SQLite 单文件、零运维；各项目通过 HTTP 接入，加新埋点不用改任何一方的表结构。

## 数据保留（三道闸）

写入速率不可预测——接一个新 kind、某条链突然刷屏、上报方 bug 循环打点，
只按天数留会在突发时把磁盘写满。而磁盘一满，同机的 go-bridge / 边车会跟着出问题。

| 闸 | 默认 | 说明 |
|---|---|---|
| `TEL_MAX_AGE` | 14 天 | 超时删除 |
| `TEL_MAX_ROWS` | 500 万行 | 行数上限，删最老的 |
| `TEL_MAX_MB` | 2048 MiB | 文件大小上限（含 WAL） |

任一触发即删最老数据，每 30 分钟检查一次，启动时先跑一次。

SQLite 特有的两个坑已处理：`auto_vacuum=INCREMENTAL` 在**建库前**开启（建库后再改
需要整库 VACUUM，锁死且要双倍磁盘），清理后调 `incremental_vacuum` 真正归还磁盘；
磁盘统计含 `-wal`（大量写入后 WAL 可能比主库还大）。

## 事件模型

为了「以后类似问题都能加进去」，表结构与业务解耦：

| 列 | 类型 | 用途与约定 |
|---|---|---|
| `dim1..dim4` | TEXT | 参与聚合的维度，**已建索引**。只放低基数字段(链名/token/池/方向)。`tx_hash`、`order_id` 这类高基数字段放 `tag` 或 `raw` —— 放进来索引会膨胀得比数据还大，按它分组也没统计意义 |
| `dim5,dim6` | TEXT | 同为维度但不建索引，留给"偶尔过滤、不常分组"的字段 |
| `val1..val4` | REAL | 聚合指标。**禁止放 wei 级金额** |
| `num1,num2` | TEXT | 精确大整数，十进制字符串。不能聚合，但排查时看得到准确数字 |
| `tag` | TEXT | 自由过滤标签 |
| `raw` | TEXT | 完整上下文 JSON。结构复杂、字段超出上述容量、或只在个案排查才看的都放这 |

**加新埋点不改表结构**，只是换一组 dim/val 的含义。各 kind 的列含义注册在
`kinds` 表里，`GET /kinds` 自描述——免得三个月后看着 `dim2` 猜它是 pool 还是 dex。

### 为什么金额不能放 val

`val` 是 float64，精确整数上限 2^53 ≈ 9.0e15，而 **18 decimals 的一个代币就是 1e18**，
已经超了 111 倍。线上真实值实测：

```
原值      27383165756963064290213
存进 val  27383165756963064643584   ← 丢 353371 wei
```

埋点是拿来排查的，数字不准就失去意义。**wei 级原始金额一律走 `num1/num2`**
(十进制字符串，精确)，`val` 只放比值(bps)、耗时、USD 金额这类量级安全的指标。
已有测试钉住这条约定。

## 接口

```
POST /ingest      批量或单条上报
GET  /query       原始事件：kind/source/chain/dim1/dim2/tag/since/until/limit
GET  /aggregate   聚合：?group=dim1&val=val1 → count/median/p10/p90/min/max/sameSign
GET  /kinds       已注册种类及各列含义
POST /kinds       注册/更新种类自描述
GET  /health      行数、磁盘占用、时间跨度
```

`since`/`until` 接受 unix 毫秒、RFC3339，或 `24h`/`7d` 这类相对时长——
排查时想的是「最近一天」，不是某个具体时间戳。

### sameSign 是关键指标

同号率区分两类完全不同的问题：

- **接近 1.00** → 系统性单向偏差：税没测出、选路不同、计价公式错。**能修，且该修。**
- **接近 0.50** → 双向抖动：本地状态滞后造成的噪声。**拦不住也不该拦。**

**务必和 `nonZero` 一起看。** 零值不参与同号率计算（既不偏正也不偏负），而线上
约 91.5% 的偏差样本是零 —— 若只剩一个非零样本，它必然"全部同号"、恒等于 1.00，
那反映的是"样本不够"而非"系统性单向"。因此非零样本少于 3 个时 `sameSign` 返回
**null**，不给一个看着像结论的数字：

```
count=13 nonZero=1  sameSign=null    样本不足，判不了
count=13 nonZero=9  sameSign=1.00    这才是真的单向偏
```

## 部署

```bash
git clone <repo> /home/chain-bridge/go-telemetry
cd <运行目录> && ./build.sh      # 源码在别处： SRC_DIR=/your/path ./build.sh
./app.sh start
./app.sh status
```

## 接入

```go
import "github.com/shacoqian/go-telemetry/client"

tel := client.New(client.Config{Endpoint: "http://127.0.0.1:4001", Source: "go-bridge"})
go tel.Run(ctx)

tel.Record(client.Event{
    Kind: "quote_deviation", Chain: "BSC",
    Dim1: token, Dim2: pool, Dim4: "buy",
    Val1: client.F(devBps), Val2: client.F(amountUsd),
})
```

`Record` **永不阻塞**：缓冲满了直接丢并计数，宁可少几条埋点也不让业务线程等 IO。
上报失败即丢弃，不重试不堆积。`client.New` 在 Endpoint 为空时返回 nil，而 nil
客户端所有方法都安全——业务代码里「配了埋点」和「没配」是同一条路径，不必到处判空。

`tel.Stats()` 里 `dropped` 持续增长说明缓冲太小或埋点打得太密。

## 现状

首个接入场景是 go-bridge 的**报价偏差**（verify_sim：本地报价 vs 执行态模拟）。
后续可加：失败原因分布、bundle 未打包、桥耗时——这些现在都只能翻日志。
