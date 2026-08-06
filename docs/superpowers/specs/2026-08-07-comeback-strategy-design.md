# Comeback 策略设计(历史分布·反败为胜)

**日期:** 2026-08-07
**状态:** 待实现
**模式:** 模拟盘(paper),不接 sidecar、不动真钱
**前置:** 扫尾策略停用(bot 当前 STOP 状态,新 bot 不加载扫尾)

---

## 1. 目标与背景

### 策略思想

基于 Polymarket 加密 5m 涨跌预测市场:统计每期获胜方在盘中曾经跌到的最低胜率(best_ask 最低点),建立历史分布。当当前期某一方的胜率跌破分布低位阈值时,认为市场出现"过度悲观"定价偏差,买入该方向赌其反败为胜。

### 与扫尾策略对比

| 维度 | 扫尾策略(停用) | comeback 策略(新) |
|---|---|---|
| 信号方向 | 买高概率赢家(≥0.97) | 买低概率输家(<阈值~0.345)赌反弹 |
| 数据来源 | WSS 盘口 + Chainlink | WSS 盘口(只取 best_ask) |
| 阈值性质 | 固定 price_min | 动态:最近 50 期第 15 百分位 |
| 触发时机 | 收盘前/结算滞后 | 盘中跌破阈值即触发 |
| 仓位 | 固定 $1/单 | 三档分位($5/$3/$1) |
| 模式 | 实盘 sidecar | 模拟盘 paper |

### 关键设计决策(已与用户对齐)

1. **不用历史数据,从当期实盘数据开始记录。** 历史全量 tick 的"盘中最低价"与实盘 WSS 离散采样的最低价口径不同,分布失真;且历史数据无法还原"下单瞬间实际成交价"。所有数据用 bot 自己的 WSS 采样,分布和触发在同一口径下自洽。
2. **数据积累与实盘模拟分为两个并行模块同时跑。** 数据积累不设上限、纯记录供调优;实盘模拟从积累数据算动态阈值并 paper 下单。
3. **三档分位仓位:** best_ask < 0.15 → $5;0.15~0.25 → $3;0.25~阈值 → $1。越低的价格赔率越好,下注越大。
4. **0.15/0.25 是绝对价格分界**(冷启动也能用),动态阈值只影响第三档上界。
5. **四品种都跑**(ETH/BTC/SOL/XRP),每品种独立分布和阈值。
6. **模拟期间不设 daily_stop:** daily_stop=0,paper 模式不限亏损、不限每日次数,只观察。daily_pnl 仍记录供看板,不作停摆依据。
7. **每期每方向只触发一次**(按方向,不按价格档)。

---

## 2. 架构:单进程双模块

```
┌─────────────────────────────────────────────────────┐
│  Rust bot (单进程)                                   │
│                                                      │
│  ┌──────────────────────────────────────┐            │
│  │  数据积累模块 (recorder)              │            │
│  │  - WSS book 更新 → 跟踪每期最低 best_ask│           │
│  │  - 窗口结束 → 判定 winner,写 comeback_dist│        │
│  │  - 不设上限,永久累积(供调优)         │           │
│  └──────────────────────────────────────┘            │
│  ┌──────────────────────────────────────┐            │
│  │  实盘模拟模块 (trader)                │            │
│  │  - 读 comeback_dist 算动态阈值(最近50期p15)│       │
│  │  - 当前期 best_ask < 阈值 → 触发信号    │           │
│  │  - 三档分位仓位                       │            │
│  └──────────────┬───────────────────────┘            │
│                 ▼                                    │
│  ┌──────────────────────────────────────┐            │
│  │  风控 rules.rs (独立 RiskState)        │           │
│  │  daily_stop=0(模拟期不设停摆)         │            │
│  └──────────────┬───────────────────────┘            │
│                 ▼                                    │
│  ┌──────────────────────────────────────┐            │
│  │  PaperBroker (mode=paper)             │           │
│  │  按 best_ask 虚拟成交,记 sim_* 表     │            │
│  └──────────────────────────────────────┘            │
│                                                      │
│  ws/market (WSS ETH/BTC/SOL/XRP up/down best_ask)    │
│  DB comeback_dist / comeback_threshold (新表)        │
└──────────────────────────────────────────────────────┘
   ❌ collector 进程取消  ❌ sidecar 取消  ❌ twap 取消
```

**要点:** 数据积累与实盘模拟同时跑,共享 WSS 数据流。数据积累无交易上限、纯记录;实盘模拟从积累数据算动态阈值并 paper 下单。无独立 collector、无历史拉取、无冷启动阻塞——bot 启动即跑,第一期能交易(只要价格够低)。

---

## 3. 数据模型(新表)

### comeback_dist

数据积累模块写:每期结算后一行,永久累积(无上限)。

```sql
CREATE TABLE comeback_dist (
  id                INTEGER PRIMARY KEY,
  window_end_ts     INTEGER,   -- 5m 窗口结束时间戳
  underlying        TEXT,      -- "eth"/"btc"/"sol"/"xrp"
  winner_side       TEXT,      -- "up"/"down" 最终获胜方
  winner_lowest_ask REAL,      -- 获胜方盘中的 best_ask 最低值
  yes_final         REAL,      -- 结算时 YES(up)最终价(1.0/0.0)
  ts                INTEGER    -- 写入时间
);
CREATE INDEX idx_cbd_underlying_end ON comeback_dist(underlying, window_end_ts);
```

### comeback_threshold

实盘模拟模块读/写:每个 underlying 一行,动态阈值缓存。

```sql
CREATE TABLE comeback_threshold (
  underlying      TEXT PRIMARY KEY,
  percentile_15   REAL,       -- 最近50期 winner_lowest_ask 第15百分位
  sample_size     INTEGER,    -- 当前样本数(<50时记录,供调优)
  updated_ts      INTEGER
);
```

**语义:** `winner_lowest_ask` = 最终赢的那一方,在盘中的 best_ask 最低点。动态阈值 = 这 50 个最低点的第 15 百分位。当前期 best_ask < 阈值 → 认为该方向"过度悲观"。

---

## 4. 信号逻辑

### 双模块处理流程(每个 WSS book 更新)

```
对 ETH/BTC/SOL/XRP 的 up asset 与 down asset 的 best_ask:
  1. 数据积累(recorder):
     - 更新当前期该品种该方向的 tracked_lowest_ask(只降不升)
  2. 实盘模拟(trader):
     a. 已触发该期该方向? → 跳过(每期每方向1次,幂等)
     b. best_ask >= 阈值? → 不触发(价格还不够低)
     c. best_ask >= 1.0?  → 不触发(零边际,上界 < 1.0)
     d. 落入哪一档? → 生成 Buy 信号 + 对应 size
     e. 风控 check(size 上限) → PaperBroker 成交
```

### 三档分位仓位表

| 触发区间 | 下注 | 赔率(赢:输) | 盈亏平衡胜率 |
|---|---|---|---|
| best_ask < 0.15 | $5 | 17:1 | ~13.2% |
| 0.15 ≤ best_ask < 0.25 | $3 | 3:1 | ~25% |
| 0.25 ≤ best_ask < 阈值(~0.345) | $1 | ~2:1 | ~34.5% |

### 方向语义

best_ask 跌破阈值的是 **up 边**(YES=up 概率低 → 市场悲观)。comeback 赌"反败为胜"——up 边被过度悲观定价 → 买 up。同理 down 边 best_ask 跌破(此时 YES>阈值)→ 买 down。**两方向独立触发,各自 1 次/期。**

### 动态阈值计算

- **始终用现有样本算 percentile_15**(样本<50 也算,值跳动但自适应)。冷启动期第一/二档用绝对分界 0.15/0.25,不依赖样本,可立即交易。
- 每期结算后:数据积累写 `comeback_dist` → 取该 underlying 最近 50 期(不足取全部)的 `winner_lowest_ask` → 排序取第 15 百分位 → 写 `comeback_threshold`。
- bot 启动时从 `comeback_threshold` 表 load 当前阈值;若表空(首次启动)则阈值未定义,只有第一/二档可触发。

### 幂等性

- 内存维护 `HashSet<(window_end_ts, underlying, side)>` 记录已触发。
- 重启从 DB `sim_fills` 恢复该期已触发的组合,避免重复下单。

---

## 5. 冷启动与降级

| 阶段 | 数据积累 | 实盘模拟 |
|---|---|---|
| 样本 0 | 照常记第一期 | 第一/二档可用(绝对分界),第三档阈值未定义→不触发第三档 |
| 样本 1-49 | 照常累积 | 三档全可用,阈值用现有样本算(跳动大) |
| 样本 ≥50 | 照常累积(无上限) | 阈值稳定,最近 50 期 p15 |

无 collector、无历史拉取、无冷启动阻塞。bot 启动即跑。

---

## 6. 风控与结算

### 风控

- 复用 `rules.rs` 的 `RiskState`,**独立实例**。
- `daily_stop = 0.0`(现有代码 `daily_stop > 0.0` 才生效,0 即不触发停摆)。
- 模拟期间不限亏损、不限每日次数,只观察。
- 仍保留的硬约束:每档 size 上限($5/$3/$1,按触发档决定)和每期每方向 1 次的幂等性。

### 结算

- 窗口结束判定 winner(由 WSS 盘口 up/down 最终价 + Chainlink 参考价决定)。
- 数据积累写 `comeback_dist`(winner_side + winner_lowest_ask)。
- 重算阈值,写 `comeback_threshold`。
- 该期已触发的 paper 订单结算:赢 +(1 - 入场价)× size / 输 -入场价 × size。

### PaperBroker

- 复用现有 `mode=paper` 虚拟成交记账。
- 按触发时 best_ask 成交,记 `sim_fills/sim_pnl/sim_positions`(现有表结构兼容)。
- daily_pnl 仍记录(供看板展示盈亏曲线),但不作停摆依据。

---

## 7. 组件清单

| 组件 | 语言 | 位置 | 职责 |
|---|---|---|---|
| `comeback.rs`(新) | Rust | `rust/src/comeback.rs` | 信号模块:阈值读取/档位判定/触发幂等/信号生成 |
| `recorder.rs`(新) | Rust | `rust/src/recorder.rs` | 数据积累:跟踪每期最低 best_ask、结算写分布表 |
| `rules.rs`(复用) | Rust | `rust/src/rules.rs` | 风控,独立 RiskState 实例,daily_stop=0 |
| PaperBroker(复用) | Rust | `rust/src/broker/` | 虚拟成交记账 |
| `ws/market`(复用) | Rust | `rust/src/ws/market.rs` | WSS ETH/BTC/SOL/XRP up/down best_ask |
| `store.rs`(扩展) | Rust | `rust/src/store.rs` | 新增 comeback_dist/threshold 表读写 |
| `config.rs`(扩展) | Rust | `rust/src/config.rs` | 新增 [comeback] 配置段 |
| `main.rs`(重构) | Rust | `rust/src/main.rs` | 双模块装配,扫尾策略停用 |
| 看板(扩展) | Python | `python/dashboard/` | comeback 盈亏/阈值/触发明细面板 |

---

## 8. 配置(config/strategy.toml)

```toml
[market]
underlyings = ["eth", "btc", "sol", "xrp"]
windows = ["5m"]

[comeback]
enabled = true              # 唯一启用策略(扫尾停用)
percentile = 15.0           # 第 15 百分位
window = 50                  # 滚动窗口大小
tier1_max = 0.15            # 第一档上界(< 0.15 → $5)
tier1_size = 5.0
tier2_max = 0.25            # 第二档上界(< 0.25 → $3)
tier2_size = 3.0
tier3_size = 1.0            # 第三档(0.25 ~ 阈值 → $1)

[broker]
mode = "paper"               # 模拟盘

# 扫尾策略相关配置段([strategy]/[twap])保留但不再加载
```

---

## 9. 测试策略

### 单元测试(Rust)

- `comeback.rs`:
  - 三档判定:best_ask 0.10→$5、0.20→$3、0.30(阈值0.345)→$1、0.40→不触发
  - 幂等:同期同方向二次触发跳过
  - 阈值未定义(冷启动):0.10→$5、0.30→不触发(第三档无阈值)
  - 动态阈值:样本<50 时用现有样本算
- `recorder.rs`:
  - tracked_lowest_ask 只降不升
  - 结算写 comeback_dist,winner 判定正确
  - 无上限累积
- `store.rs`:
  - comeback_dist 写入 + 按最近 N 期读阈值
  - percentile_15 计算正确(手算样本对照)
- `rules.rs`:
  - daily_stop=0 时不触发停摆

### 集成测试

- 模拟 WSS book 流:验证双模块协同(积累+触发+结算)
- 看板 API:comeback 阈值/盈亏/触发明细端点

---

## 10. 非目标(YAGNI,本 spec 范围外)

- ❌ 实盘 sidecar 接入(模拟验证 edge 后再上)
- ❌ Chainlink RTDS 依赖(只用 WSS best_ask)
- ❌ 历史数据拉取/collector 进程
- ❌ Kelly 仓位(先用固定三档)
- ❌ 跨品种对冲
- ❌ 限价单(只用 paper 虚拟成交)

### TWAP 判断明确排除(重要)

本 comeback 策略**不带任何 TWAP 判断**,纯靠 best_ask 跌破阈值触发,赌"反败为胜"。

**下一个独立模型(另起 spec)** 会叠加 TWAP 判断:顺着趋势做,当策略发现市场反转信号出现时再下单(顺势 comeback,而非纯跌破阈值)。两模型独立:
- 本 spec:无 TWAP,跌破阈值即触发。
- 下一 spec:带 TWAP,等反转信号再触发(顺势)。

`[twap]` 配置段在本 spec 保留但**不加载**,留给下一模型使用。实现时 comeback 信号链路不得耦合 TWAP 门控,保持纯净以便下一模型独立叠加。
