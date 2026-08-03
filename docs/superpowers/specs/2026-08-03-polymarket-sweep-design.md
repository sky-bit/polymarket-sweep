# 扫尾机器人(Polymarket Sweep Bot)设计文档

日期:2026-08-03
状态:已批准,待实现

## 1. 背景与目标

### 1.1 目标用户

监控对象:`0x13f0bcec1e2e60ec9acc3bee4d2da2fe9694a50f`(昵称 Caring-Memory)。
一个稳定的超高频"扫尾"交易者,2026-03-24 → 08-03(约 3 个月)画像:

- 101,448 条 activity / 87,303 笔成交 / 12,676 个市场 / 总成交 $2,687 万
- **净盈亏 +$86,658**,胜率(按市场)99.16%,平均赢 +$17,平均输 -$1,233
- 加密涨跌盘净 +$21,860($569 万量);非加密盘(体育/电竞)净 +$64,799($2,117 万量),但亏损 62 笔共 -$96,427
- 策略指纹:100% BUY,只在 **0.99 / 0.999** 两个价位买;BTC/ETH/XRP/SOL 5 分钟涨跌盘为主(BTC 占 24,807 笔);买入时机=窗口结束前中位数 9 秒(部分在名义结束后仍在买,结算有延迟);单窗口只买一边(348 个窗口 0 次双边);高频小额加仓(中位间隔 2 秒,单窗口最高 73 笔);赢家 REDEEM 提现 $1/股,输家全额吃损。

### 1.2 机器人目标

1. **复刻+改进扫尾策略**:自动化做加密涨跌盘"临收盘买接近确定边",用回测校准参数并加风控(只做加密盘、限仓、时机过滤),规避目标用户的亏损陷阱(体育盘重仓、个别加密盘买太早/仓位过大被翻盘)。
2. **持续监控目标用户**:只做数据积累与分析,不跟单。定期看板呈现他的行为变化,由用户决定是否调整我们的策略。

### 1.3 明确边界(默认,可改)

- 回测与 bot 第一版**只做加密涨跌盘**(BTC/ETH/XRP/SOL 5 分钟为主,占目标用户量 96%+)。
- **不做体育/电竞盘**:目标用户 +$64,799 的非加密超额收益是主动押注非确定性事件,与"扫尾"不同源,风险形态完全不同(最大单笔亏 -$11,568)。
- 模拟盘优先;`LiveBroker` 在本期实现(签名逻辑做完)但默认不连实盘。

## 2. 策略研究结论(数据依据)

- **结算规则**:涨跌盘结算源为 **Chainlink**(如 BTC/USD data stream)。"Up" 成立当窗口结束价 ≥ 窗口开始价。→ 双信号的行情源必须是 Chainlink,不是 Binance。
- **已结算市场赢家**:gamma 市场对象 `outcomePrices` 按 `outcomes` 顺序给出 ["1","0"],= 结算赢家。→ 回测可用它定赢家。
- **历史价格**:`clob.polymarket.com/prices-history?market=<asset_id>&startTs=&endTs=&fidelity=1` 返回每分钟价格序列(需带 startTs/endTs 才有数据)。→ 回测信号层数据源。
- **14 天样本教训**:样本窗口敏感(7 月低谷误判为净亏);回测/结论必须以全量 3 个月为准。
- **亏损结构**:加密盘 45 个市场共 -$35,522(最大 -$3,013);非加密盘 62 个共 -$96,427(最大 -$11,568 巨人让分)。加密盘亏损集中在"买太早(>20s)/最后 2-3s 被翻盘"。

## 3. 技术架构

### 3.1 仓库结构

```
polymarket-sweep/
├── rust/                          # 交易核心(Rust,raw API,延迟敏感)
│   └── src/
│       ├── main.rs                # 事件循环/CLI
│       ├── config.rs              # 读 strategy.toml
│       ├── ws/
│       │   ├── mod.rs
│       │   ├── market.rs          # CLOB market channel WSS
│       │   └── rtds.rs            # Chainlink 实时价 (crypto_prices_chainlink)
│       ├── signal.rs              # 双信号判定
│       ├── rules.rs               # 时机窗/限仓/日亏停/冷却
│       ├── broker/
│       │   ├── mod.rs             # Broker trait
│       │   ├── paper.rs           # 模拟成交(对实时盘口)
│       │   └── live.rs            # EIP-712 签名 + POST /order(实现,默认不启用)
│       ├── store.rs               # SQLite 读写
│       └── cli.rs
├── python/
│   ├── pyproject.toml
│   ├── data/
│   │   ├── polymarket_api.py      # data-api/gamma/clob 客户端(限速退避)
│   │   ├── binance.py             # Binance 1min klines(回测行情代理)
│   │   ├── import_history.py      # 3 个月历史入库 SQLite
│   │   └── monitor.py             # 增量监控目标用户(每5分钟)
│   ├── backtest/
│   │   ├── signal_backtest.py     # 信号层回测
│   │   ├── rules_backtest.py      # 规则层回测(重放目标用户成交)
│   │   ├── param_sweep.py         # 参数网格扫描
│   │   └── metrics.py             # PnL/胜率/回撤/Sharpe
│   ├── analysis/
│   │   └── user_profile.py        # 目标用户画像
│   └── dashboard/
│       ├── app.py                 # FastAPI
│       └── static/index.html      # ECharts 单页
├── config/strategy.toml           # Rust 策略参数(回测校准写入)
├── sweep.db                       # 共享 SQLite(WAL)
├── data/                          # 原始 JSON 缓存
└── docs/superpowers/specs/
```

### 3.2 技术栈

- **Rust**:tokio / reqwest / tokio-tungstenite / alloy(EIP-712 签名)/ rusqlite / serde / tracing / anyhow
- **Python**:Python 3.11+ / fastapi / uvicorn / requests / pandas / numpy / pytest
- **存储**:SQLite(WAL 模式),Rust 写 sim 表,Python 写分析表,共享读
- **平台**:Windows 本机;Rust 用 stable toolchain

### 3.3 数据流闭环

```
Python monitor 轮询目标用户 activity ──▶ SQLite activity(幂等)
        ↘
Python 回测校准 ──▶ 最优参数 ──▶ config/strategy.toml
        ↘
Rust 热路径读参数 ──▶ WSS 盘口 + Chainlink ──▶ PaperBroker 模拟成交 ──▶ SQLite sim_*
        ↘
Dashboard:目标用户画像 + 回测结果 + 模拟盘表现
```

## 4. 模块设计

### 4.1 数据层 Python `data/`

**polymarket_api.py** — 三个基站的薄客户端:
- data-api `https://data-api.polymarket.com/activity`(start/end/offset/limit)
- gamma `https://gamma-api.polymarket.com/markets/slug/{slug}`(outcomes/outcomePrices/clobTokenIds)
- clob `https://clob.polymarket.com/prices-history`(market/startTs/endTs/fidelity)
- Cloudflare IP 限速 → 请求间 sleep + 指数退避

**import_history.py** — 把已拉取的 `act_full/*.json`(3 个月,101k 行)导入 SQLite `activity` 表。

**monitor.py** — 增量监控:每 5 分钟轮询 `activity?user=<目标>&start=<上次最大timestamp>`,新行按 (txHash, conditionId) 幂等插入;同时可选增量拉取目标用户交易过的新市场到 `markets` 表。

### 4.2 回测引擎 Python `backtest/`

**signal_backtest.py(信号层)** — 回答"买 0.99+ 边到底赚不赚":
- 样本:目标用户交易过的 BTC/ETH/XRP/SOL 5m 市场(3 个月内,数千个)
- 对每个市场:gamma 拿 outcomes/outcomePrices(赢家)+ clobTokenIds;对两个 token 拉 prices-history(1min),重建"某边价格何时 ≥ 阈值"+"距收盘 N 秒"
- 模拟规则:在信号满足时以阈值价买入,结算按赢家计 ±
- 输出:基础胜率、每参数组合收益、价格阈值 × 时机窗 热力图

**rules_backtest.py(规则层)** — 把目标用户 87,303 笔成交重放经过我们的过滤规则,量化风控改进 vs 他的基线:
- 过滤:市场类型(只加密)、价格阈值(≥0.99 / ≥0.999)、时机窗(≤N 秒)、单窗口限仓、日亏停、亏损冷却
- 输出:应用各规则前后的 PnL/胜率/最大回撤

**param_sweep.py** — 网格扫描:
- 维度:entry_window_s ∈ {3,5,10,15} · price_threshold ∈ {0.99,0.999} · max_size_per_window ∈ {50,100,250} · only_5m ∈ {true,false} · daily_stop ∈ {50,100,off} · cooldown_after_loss ∈ {0,1,3 窗口}
- 按总 PnL / 回撤 / 夏普 排序,写入 `config/strategy.toml`

**metrics.py** — 总 PnL、胜率、最大回撤、Sharpe、每窗口统计。

### 4.3 策略引擎 Rust `rust/`

**双信号(signal.rs)**:
1. 盘口信号:market channel WSS 维护各 token 订单簿,某边 best_ask ≤ threshold(0.99/0.999)→ 该边为候选 favorite
2. 行情确认:RTDS `crypto_prices_chainlink` 当前价 vs 该窗口开盘基准价,方向一致才放行
3. 两者都满足 → 触发 BUY 候选

**rules.rs(风控门)**:
- 时机:距窗口结束 ≤ entry_window_s 才允许(回测校准)
- 单窗口限仓 max_size_per_window
- 日亏停 daily_stop(当日模拟亏损达阈值,停止当日交易)
- 亏损后冷却 cooldown_after_loss(窗口数)
- 单窗口只允许一边

**每窗口开盘基准价**:窗口开始时记录 Chainlink 价格(实时维护,窗口滚动)。
> 实现注意:结算规则为"窗口结束价 ≥ 窗口开始价"(Chainlink)。"窗口开始"的确切取价时刻/取价方式需在实现期用已结算市场的 `outcomePrices` 交叉验证(对齐到分钟级 Binance klines 的 open 价),确认口径一致后再上线;这是经验性问题,不是悬而未决的设计缺口。

**市场范围(config/strategy.toml)**:`underlyings = ["btc","eth","xrp","sol"]`、`windows = ["5m"]`,可配置。Rust 启动时据此动态订阅当前活跃窗口的 token。

### 4.4 模拟盘 Rust `rust/broker/`

**Broker trait**:
```rust
trait Broker {
  fn get_balances(&self) -> ...;
  fn place_order(&self, order: Order) -> ...;
  fn cancel(&self, id) -> ...;
  fn get_positions(&self) -> ...;
}
```
- **PaperBroker**:从 WSS 实时盘口读取 best ask/深度,按阈值价模拟成交;结算时赢家按 $1/股入账;写入 SQLite `sim_fills` / `sim_positions` / `sim_pnl`
- **LiveBroker**:alloy 实现 EIP-712 订单签名(domain "Polymarket CTF Exchange"/v2/chainId 137,Order 类型:salt/maker/signer/tokenId/makerAmount/takerAmount/side/signatureType/timestamp/metadata/builder)+ L2 HMAC 认证头 + `POST /order`。本期实现但默认 `mode=paper`,不连实盘。

**WSS(ws/)**:
- market channel:`wss://ws-subscriptions-clob.polymarket.com/ws/market`,订阅 `{"assets_ids":[...],"type":"market","custom_feature_enabled":true}`,10s `PING` 心跳,断线重连
- RTDS:`wss://ws-live-data.polymarket.com`,`crypto_prices_chainlink` topic(结算源)

### 4.5 看板 Python `dashboard/`

FastAPI 端点:
- `GET /api/user/overview` — 日频成交量、净盈亏、胜率、均价分布
- `GET /api/user/strategy` — 价格分布、时机分布、underlying、加仓间隔
- `GET /api/user/losses` — 亏损事件列表(含非加密盘)
- `GET /api/backtest/results` — 参数扫描排行
- `GET /api/paper/pnl` — 模拟盘 PnL 曲线、持仓、信号
- `GET /` — ECharts 单页看板(三区块)

## 5. 测试

- **Rust**(cargo test):signal 判定、rules 门控、broker(用 mock 盘口)、config 解析
- **Python**(pytest):polymarket_api mock、回测确定性(同输入同输出)、rules_backtest 与手工案例对照、看板 API 冒烟
- 回测数据源打标签(来源/时间窗),便于复现

## 6. 实施顺序

1. Python 数据层:SQLite schema + import_history + monitor
2. Python 回测:signal_backtest → rules_backtest → param_sweep(出关键结论)
3. Rust 热路径:WSS + signal + rules + PaperBroker + store(mode=paper 跑起来)
4. Rust LiveBroker 签名实现(不启用)
5. Python 看板:FastAPI + ECharts
6. 测试收尾 + 文档

## 7. 风险与缓解

| 风险 | 缓解 |
|---|---|
| 行情代理(Binance)与 Chainlink 结算源偏差 | 回测用 gamma outcomePrices 验证;实时用 Chainlink RTDS |
| data-api Cloudflare 限速 | 请求 sleep + 指数退避 + 增量断点续拉 |
| WSS 断连 | 10s 心跳 + 指数重连 + 状态重建 |
| 最后几秒流动性不足(深度<下单量) | PaperBroker 按盘口深度截断模拟;限仓 |
| 小样本回测过拟合 | 全量 3 个月 + 时间窗分片验证 |
| SQLite 并发写(Rust/Python) | WAL 模式,各自表分区写入 |
