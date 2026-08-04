# Polymarket 扫尾机器人

复刻并改进"临收盘买加密涨跌盘接近确定边"策略。Rust 热路径实时模拟盘 + Python 数据/回测/看板。

## 快速开始

前置:Python 3.11+(本项目用 3.14)、Rust stable(cargo 1.93)。Windows / Git Bash。

```bash
# 1. 导入 3 个月历史(已有 act_full/ 原始 JSON)
python scripts/import_history.py

# 2. Python 测试
python -m pytest python/tests -q

# 3. Rust 测试
cd rust && cargo test

# 4. 模拟盘(需 config/strategy.toml;WSS 需走代理 CONNECT 隧道,见"网络说明")
cd rust && cargo build && cargo run

# 5. 看板(另开终端)
python -m uvicorn dashboard.app:app --app-dir python --port 8000
# 浏览器打开 http://127.0.0.1:8000
```

## 架构

- `rust/`:WSS 盘口(CLOB market channel)+ Chainlink 行情(RTDS)→ 双信号 → 风控门 → PaperBroker → SQLite
- `python/`:目标用户监控、两层回测(信号层/规则层)、参数扫描、FastAPI+ECharts 看板
- `sweep.db`:共享 SQLite(WAL)。Rust 写 `sim_fills / sim_positions / sim_pnl / signals`,Python 写 `activity / markets / backtest_results`,跨语言只读共享

### 策略闭环

```
Python monitor 轮询目标用户 activity ──▶ SQLite activity(幂等)
        ↘
Python 回测校准 ──▶ 最优参数 ──▶ config/strategy.toml
        ↘
Rust 热路径读参数 ──▶ WSS 盘口 + Chainlink ──▶ PaperBroker 模拟成交 ──▶ SQLite sim_*
        ↘
Dashboard:目标用户画像 + 回测结果 + 模拟盘表现
```

策略:时钟式发现当前 5 分钟 BTC/ETH/XRP/SOL 涨跌盘(`{underlying}-updown-5m-{bucket}`)→ 订阅盘口 + Chainlink 行情 → 窗口结束前最后 3 秒(名义结束后 60 秒结算滞后窗口内亦可买)买"接近确定边"(≥ 0.99)→ 结算按赢家计 ±。结算源是 Chainlink,因此行情源用 RTDS 而非交易所。

## 参数(config/strategy.toml)

由 Task 8 参数扫描(risk-adjusted)写入并被 Rust 消费:

| 键 | 值 | 含义 |
|---|---|---|
| `price_min` | 0.99 | 只买价格 ≥ 0.99 的"确定边" |
| `entry_window_s` | 3 | 窗口结束前最后 3 秒入场 |
| `max_size_per_window` | 250 | 单窗口最大持仓(股) |
| `daily_stop` | 100.0 | 单日累计亏损熔断(美元) |
| `cooldown_after_loss` | 0 | 亏损后冷却窗口数 |
| `only_5m` | true | 只做 5 分钟涨跌盘 |
| `[broker] mode` | `"paper"` | 模拟盘模式 |

## 模拟盘 vs 实盘

- 当前为 `mode = "paper"`:`PaperBroker` 对实时盘口模拟成交,初始现金 $10,000。
- `LiveBroker`(`rust/src/broker/live.rs`)本期实现了 L2 认证签名
  `urlsafe_base64(HMAC-SHA256(base64_decode(secret), ts+method+path+body))`,并有单测
  `l2_sig_format` 验证签名不含 `+` `/` 等 urlsafe 字符;但 `place_buy` 恒返回
  `live broker disabled (mode=paper)`,**实盘启用已留待后续**——需先用真实 secret
  做端到端验签通过后,再放开 `place_buy` 并接入交易员 / API key 配置(见设计文档 §1.3)。

## Sidecar 执行层(Python FastAPI)

「Rust 热路径 → Python sidecar → Polymarket CLOB」的实盘执行骨架(`python/executor/`)。
Rust 主循环在 `mode=sidecar` 下把下单/结算决策发到本机 sidecar HTTP API;Rust 与 sidecar
共享同一个 `sweep.db`(live_orders 表)订单账本,sidecar 单写者负责订单生命周期状态机
(SUBMITTED→OPEN→FILLED→REDEEMED)。

### 架构

```
Rust 热路径(mode=sidecar)──HTTP──▶ sidecar(FastAPI:8899)──▶ py-clob-client-v2 ──▶ Polymarket CLOB
    │                                 │   ├─ OrderTracker   (SQLite live_orders 状态机 + 幂等 + 崩溃恢复)
    │                                 │   ├─ Executor       (下单/撤单/余额/持仓,薄封装 SDK)
    │                                 │   └─ RedemptionService (结算→REDEEMED 记账)
    └────────────── sweep.db(共享账本,跨语言只读) ◀───────────┘
```

- `python/executor/app.py`:`create_app` 暴露 `/order /cancel /redeem/{cid} /open_orders /balance /positions /health`;
  拒单原因回写 `missed_windows`(Rust 侧)。
- `python/executor/order_tracker.py`:状态机 + SQLite 持久化 + 防重复下单(同 condition 只允许一个活跃订单,FILLED 后重放 → 409)。
- `python/executor/client.py`:`Executor` 封装 `py-clob-client-v2`;测试注入 `FakeClobClient`(与 SDK v1.1.0 面同构)。
- `python/executor/redemption.py`:`REDEEMED` 终态记账(真实链上 redeem 广播推迟,范围外)。

### .env.executor(模板)

```bash
# 复制为仓库根 .env.executor(已被 gitignore),sidecar 启动时自动加载
CLOB_HOST=http://127.0.0.1:18080      # mock | Amoy 测试网 CLOB | https://clob.polymarket.com(生产)
CLOB_SIGNER_KEY=0x...                  # 签名私钥(必填,缺失 fail fast)
CLOB_FUNDER=0x...                      # 资金账户(可空 = signer)
CLOB_CHAIN_ID=137                      # 137 Polygon / 80002 Amoy
CLOB_API_KEY=                          # 已有 API key;空则启动时 create_or_derive
CLOB_API_SECRET=
CLOB_API_PASSPHRASE=
CLOB_SIGNATURE_TYPE=0                  # auto | 0 EOA | 2 Gnosis Safe
CLOB_DB_PATH=sweep.db
SIDECAR_HOST=127.0.0.1
SIDECAR_PORT=8899
# 生产主机需要双联锁:env 的 ALLOW_REAL=1 + CLI 的 --real
ALLOW_REAL=0
```

## 订单对账层(`python/executor/reconcile.py` + Rust 启动 fail-closed)

解决实盘最关键缺口(P1B-05/06):**丢失响应的不可见仓位** —— place_buy 网络失败时 SDK 抛
异常 → 预留行被标 FAILED 且无真实单号,但交易所可能已成交,任何层都查不到。

- `ReconciliationService.reconcile_startup()`:对每个需对账行(SUBMITTED/OPEN/PARTIAL +
  FAILED 无单号)——
  - 有真实单号 → `get_order` 采纳真实状态
  - 无单号(歧义)→ `get_open_orders(asset_id=token)` 查证:查到=采纳真实仓位;查不到=
    确定无仓位 → `REFUNDED`(终态"无仓位",条件可重试,解锁 FOK 零成交重试)
  - 查证失败 → `unresolved`(保守保留原状态)
- `reconcile_remote()`:全量 open orders 里 tracker 不知道的远程单(P1B-06 告警)。
- **Rust 启动 fail-closed**:sidecar 模式启动时调 `POST /reconcile`,`unresolved>0` 或请求失败
  → `trading_enabled=false`(不可见仓位未澄清前绝不新开)。
- 触发:sidecar 启动自动跑 + `POST /reconcile` 手动。

## TWAP 翻转预警门(`python/executor/twap.py` + `rust/src/twap.rs`)

扫尾最大的实证风险是"极端翻转":book 在收盘后把 favorite 定价到 0.99+,但 Chainlink 结算
反向修正(1/58 翻盘吞掉 ~40 个赢单)。用户实测翻转前 **Chainlink 价/30s/60s TWAP 会先朝反方向
漂移几十秒**,盘口的 99 是滞后才崩——因此 TWAP 是领先指标。

### 架构

```
python/executor/twap.py(独立服务 :8901)         rust/src/twap.rs(买入门)
AsyncPublicClient.subscribe(30s+60s TWAP×7)      TwapClient.get(underlying) → (twap30, twap60)
→ TwapHub 内存最新值                              gate_allow(side, twap30, twap60, ref, ε)
FastAPI: GET /twap/{underlying} /health          → 与 favorite 同向才放行,否则跳过
```

- **门逻辑**:favorite=Down 时 `twap30 > twap60 + ε`(最近 30s 平均高于 60s = 价格回升 = 翻盘预警)
  或 TWAP 穿回开盘参考价 → 跳过;Up 对称。ε 为相对阈值(默认 0.05%)。
- **fail-closed**:TWAP 服务不可达 / 无数据 → 跳过买入(原因 `TWAP服务不可用` / `TWAP翻盘预警`,
  看板 `missed_windows` 可见)。
- **运行**(先于 bot 启动,需 ~30s 预热连接):
  ```bash
  PYTHONPATH=python python -m executor.twap --port 8901
  ```
- **启用**:`config/strategy.toml` `[twap] enabled = true`(默认 false;服务必须已运行)。

### 运行

```bash
# 依赖(锁定 py-clob-client-v2==1.1.0 + polymarket-client==0.3.0,升版前先跑 wire probe,见 requirements.txt)
pip install -r requirements.txt

# 端到端验证(自启 mock CLOB + sidecar,模拟 Rust 调用,打印 E2E PASS)
cd python && python scripts/e2e_sidecar.py
# 等价 pytest 版本(全量闭环断言)
python -m pytest python/tests/test_e2e_sidecar.py -q

# 启动 sidecar(连 mock / 测试环境)
python -m executor --host 127.0.0.1 --port 8899
```

### 安全联锁(ALLOW_REAL=1 + --real 双联锁)

生产主机 `https://clob.polymarket.com` 被双层联锁:

1. `executor/config.py:load_config`:host 命中 `PROD_HOSTS` 且环境变量 `ALLOW_REAL != "1"` → 直接抛错拒绝启动。
2. `executor/__main__.py`:host 命中生产且未传 CLI 标志 `--real` → `REFUSED` 退出。

只有 `ALLOW_REAL=1`(env)与 `--real`(CLI)同时满足才允许连生产 CLOB——任一缺失 fail closed。
另有运行时联锁:`app.py` 的 `/order` 先做盘口复核(价格/深度不符即拒),下单异常一律把预留行
标记 FAILED,绝不复买。

### 目标环境

| 环境 | `CLOB_HOST` | 说明 |
|---|---|---|
| mock | `http://127.0.0.1:18080` | 离线确定性,e2e 脚本/测试默认 |
| Amoy 测试网 | 测试网 CLOB(URL 待配) | 需真实签名,骨架期未验 |
| 生产 | `https://clob.polymarket.com` | 双联锁 + 真实资金,未启用 |

### 执行层测试

`python/executor` 覆盖率 ≥80%(当前 88%)。端到端闭环(下单→成交→结算→赎回→幂等→账本关闭)
在 `python/tests/test_e2e_sidecar.py` + `python/scripts/e2e_sidecar.py`。

## 看板

FastAPI + ECharts 单页(`python/dashboard/`),三个区块对应三个只读接口:

| 接口 | 内容 | 数据来源 | 何时有数据 |
|---|---|---|---|
| `/api/user/overview` | 目标用户净盈亏/胜率/市场数 | `activity` | import_history 导入后即有 |
| `/api/backtest/results` | 回测结果 Top20 | `backtest_results` | 跑过信号层/规则层回测或参数扫描后 |
| `/api/paper/pnl` | 模拟盘权益曲线 | `sim_pnl` | Rust 模拟盘跑过一轮并结算后 |

注意:**看板不回填数据**。回测 / 模拟盘图表只在对应写入后填充——启动看板前先跑
回测或 `cargo run` 模拟盘,否则相应图表为空。

## 网络说明

本开发机为 proxy-only 网络:直连外部 TCP(IPv4/IPv6)均被黑洞,一切出网流量必须走本机
代理。Rust 的 WSS 客户端(`rust/src/ws/mod.rs`)会依次读取
`HTTPS_PROXY / https_proxy / HTTP_PROXY / http_proxy` 环境变量:有代理则先连本机代理
再发 HTTP CONNECT 隧道到目标 host:port;无代理则直连(IPv4 优先 + 每地址 5s 超时)。
因此运行模拟盘或 Python 数据拉取前需确保代理环境变量就位,例如:

```bash
export HTTPS_PROXY=http://127.0.0.1:7897   # 本机代理端口按实际调整
```

## 目录

```
polymarket-sweep/
├── rust/                          # 交易核心(Rust,实时热路径)
│   └── src/
│       ├── main.rs                # 事件循环(paper 模式闭环)
│       ├── config.rs              # 读 config/strategy.toml
│       ├── engine.rs              # 时钟式市场发现(gamma slug)
│       ├── market_state.rs        # 窗口解析 / 资产符号映射
│       ├── signal.rs              # 双信号判定 + 入场门
│       ├── rules.rs               # 风控门(时机 / 限仓 / 日亏停 / 冷却)
│       ├── broker/
│       │   ├── mod.rs             # Broker trait
│       │   ├── paper.rs           # PaperBroker 模拟成交
│       │   └── live.rs            # LiveBroker L2 签名(实现,未启用)
│       ├── store.rs               # SQLite 读写 sim_* / signals
│       └── ws/
│           ├── mod.rs             # WSS 连接助手(代理 CONNECT 隧道)
│           ├── market.rs          # CLOB market channel 盘口
│           └── rtds.rs            # Chainlink 实时价(crypto_prices_chainlink)
├── python/
│   ├── data/                      # polymarket_api / import_history / monitor / db
│   ├── backtest/                  # signal_backtest / rules_backtest / param_sweep / metrics
│   ├── dashboard/                 # FastAPI app + static/index.html(ECharts)
│   └── tests/                     # pytest 测试(25 个)
├── scripts/import_history.py      # 入口脚本:导入 3 个月历史
├── config/strategy.toml           # 策略参数(Rust 消费,回测校准写入)
├── sweep.db                       # 共享 SQLite(WAL)
├── data/                          # 原始 JSON 缓存
└── docs/superpowers/              # specs(设计文档)+ plans(19 任务实现计划)
```

## 测试

- Python:`python -m pytest python/tests -q`(25 个测试)
- Rust:`cd rust && cargo test`(29 个测试,含配置解析 / 市场发现 / 双信号 / 风控门 / 纸面成交 / 盘口与行情解析 / L2 签名格式)
- 构建:`cd rust && cargo build` 需通过

## 文档

- `docs/superpowers/specs/2026-08-03-polymarket-sweep-design.md`:设计文档(目标用户画像、策略研究结论、架构、模块设计)
- `docs/superpowers/plans/2026-08-03-polymarket-sweep.md`:实现计划(Task 1-19)
