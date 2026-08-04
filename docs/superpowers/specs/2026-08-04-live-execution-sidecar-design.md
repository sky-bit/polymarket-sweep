# 实盘执行层 sidecar 设计文档(Live Execution Sidecar)

日期:2026-08-04
状态:已批准,待实现
前置:docs/live-trading-checklist.md(Phase 0 已完成,本篇是 Phase 1-3 的骨架)

## 1. 背景与目标

### 1.1 现状

纸面原型已成熟(Phase 0 完成:孤儿结算恢复 / 重启状态恢复 / kill switch),7 品种自动交易,
模拟盘权益 ~$9,910。**实盘最大缺口 = 执行层**:`rust/src/broker/live.rs` 的 `place_buy`
恒返回 `live broker disabled (mode=paper)`,只有 L2 HMAC 签名已实现。

live-trading-checklist 将其拆为 P1A 结算赎回链 / P1B 订单生命周期 / P1C 钱包与 Approval /
P1D 数值安全 / P1E 认证签名(约 8-9 开发者-日)。

### 1.2 本次目标(用户确认)

**建执行层骨架**:P1A-P1E 代码 + 签名 known-answer 验证 + 订单生命周期,mock/沙盒测试,
**不碰真钱**。账号/资金已就绪(实盘 API key + 已充值钱包),但骨架期被安全联锁锁死。

### 1.3 关键决策(用户确认)

1. **执行方案 = Python sidecar + py-clob-client-v2**。
   - 理由:签名正确性 > 性能(策略低频,每小时几单);官方 SDK 是 EIP-712 签名 + 订单生命周期
     的参考实现,消掉整类"签名字节不匹配"风险;契合 development-workflow 的"优先复用
     battle-tested"原则;绕开 alloy mnemonic feature 被 yank 的问题。
   - **SDK 选择修正(2026-08-04)**:原始 `py-clob-client` 仓库已归档不维护,官方文档推荐
     **`py-clob-client-v2`**(`github.com/Polymarket/py-sdk`)。v2 签名类型清晰
     (`SignatureTypeV2`:0=EOA / 1=POLY_PROXY / 2=POLY_GNOSIS_SAFE / 3=POLY_1271),
     支持 `create_and_post_market_order(FOK/FAK)`、`cancel_order(OrderPayload)`,
     chain 137(Polygon)与 **80002(Amoy 测试网)**——后者提供真实 CLOB 协议的沙盒目标。
2. **钱包类型可配置 + 自动检测**:funder 合约有 GnosisSafe 代码 → 签名类型 2/3,否则 0/1;
   `CLOB_SIGNATURE_TYPE` 可覆盖。
3. **测试目标**:本地 MockClobServer 为主(确定性 / 离线 / CI 可跑);Amoy 测试网可选
   (真实协议 / 真实签名 / 测试 USDC);生产 CLOB 锁死。
4. **Rust 侧只做决策,sidecar 只做执行与结算**。边界干净,互不渗透。

## 2. 架构

```
Rust 热路径(已有,不动信号/风控)                Python executor sidecar(新增)
┌──────────────────────────────┐   HTTP    ┌──────────────────────────────────────────┐
│ WSS盘口 + RTDS行情 → 双信号   │ ───────▶ │ FastAPI @127.0.0.1:8899                   │
│ → RiskState → Broker          │ 127.0.0.1 │  ├ Executor → py-clob-client-v2          │
│   .place_buy(改 async trait)  │          │  ├ OrderTracker(生命周期状态机+崩溃恢复)   │
│ store.rs 新增 live_orders 读写│          │  ├ RedemptionService(结算确认→赎回→余额)   │
└──────────────────────────────┘          │  ├ WalletService(签名类型检测+allowance)   │
                                          │  ├ Numeric(Decimal 边界 + tick 量化)        │
                                          │  └ MockClobServer(骨架期测试目标)           │
                                          └──────────────────────────────────────────┘
```

- `[broker] mode = "paper" | "sidecar"`。paper 默认不破坏;sidecar 显式开启。
- **安全联锁**:sidecar 只接受 mock/Amoy 主机;连生产 CLOB 需 `ALLOW_REAL=1` 环境变量
  + `--real` CLI 双重确认。骨架期(无 `ALLOW_REAL`)物理上连不上真钱。
- 密钥放 sidecar `.env`(gitignored),遵循 Python 规范(dotenv + `os.environ[]`)。
- 看板复用 `missed_windows` 面板:sidecar 拒单原因写回该表,原因字段标识 `live-*`。

## 3. 组件

### 3.1 Python executor(`python/executor/`)

| 文件 | 职责 | 清单项 |
|---|---|---|
| `config.py` | dotenv + `os.environ[]` 加载;`ExecutorConfig` frozen dataclass;启动时校验必填密钥缺失即 fail | — |
| `client.py` | `Executor` 封装 ClobClient:auth(L1 `create_or_derive_api_creds` / L2 creds)、`place_buy`、`cancel`、`get_order`、`get_balance`、`get_positions`、redeem 助手 | 1B/1A |
| `order_tracker.py` | 订单状态机 SUBMITTED/OPEN/FILLED/PARTIAL/CANCELLED/FAILED;SQLite `live_orders`;启动对账未知订单;同一 token+window 幂等(一单在飞) | P1B-01~08 |
| `redemption.py` | 结算确认(CLOB `/markets/{condition_id}` + 链上双源)→ 持仓确认 → redeem eligibility(赢家 token / neg-risk)→ redeem 交易 → 上链确认 → 余额刷新 → 本地账本关闭 | P1A-01~07 |
| `wallet.py` | 签名类型自动检测 + 检查 USDC(0x2791…4174)/条件代币(0x4D97…6045)对 Exchange(0x4bFb…982E)/NegRisk(0xC5d5…0f80a)/NegRiskAdapter(0xd91E…5296)的 allowance;授权 helper(骨架期只查不执行) | P1C |
| `numeric.py` | Decimal 边界:拒 NaN/Inf;price 按 `get_order_book` 的 tick_size 量化;size 量化 | P1D |
| `mock_clob.py` | 本地 mock CLOB(FastAPI):`/auth`、`POST /order`、`GET /data/order(s)`、`/data/balance`、`/data/positions`、`/markets/{condition_id}`、cancel;确定性 fixture,可注入盘口/成交结果 | P3 |
| `app.py` | FastAPI HTTP API:`POST /order`、`GET /order/{id}`、`POST /cancel/{id}`、`GET /balance`、`GET /positions`、`POST /redeem/{condition_id}`、`GET /open_orders`、`GET /health` | 对接 Rust |

### 3.2 Rust 改动(小且受控)

- `Broker` trait 改 async(`async_trait` crate 或 `BoxFuture`),`PaperBroker` 包装原同步逻辑。
- `live.rs` → `SidecarBroker`:`place_buy` POST 到 sidecar,返回 `Fill { asset, size, price, ts, order_id }`;
  sidecar 不可达 → `Err` → 上层不建仓(fail-closed)。
- `Broker::cash()` 在 sidecar 模式返回真实/模拟 USDC 余额(sidecar `/balance`,Rust 侧 TTL 缓存)。
- `store.rs` 新增 `live_orders` 读写;settle 分支在 sidecar 模式触发 `POST /redeem/{condition_id}`。

### 3.3 配置与密钥

`config/strategy.toml`:
```toml
[broker]
mode = "sidecar"          # paper | sidecar
sidecar_url = "http://127.0.0.1:8899"
live_tif = "FOK"          # FOK | FAK,默认 FOK(全成或全撤,匹配纸面"只做整仓")
```

sidecar `.env`(gitignored):
```ini
CLOB_HOST=https://clob.polymarket.com     # 骨架期=mock/Amoy;生产锁 ALLOW_REAL=1 + --real
CLOB_CHAIN_ID=137                         # 137 Polygon | 80002 Amoy
CLOB_API_KEY=...                          # L2 creds(或 create_or_derive_api_creds 自动生成)
CLOB_API_SECRET=...
CLOB_API_PASSPHRASE=...
CLOB_SIGNER_KEY=...                       # EOA 私钥(L1 签名)
CLOB_FUNDER=...                           # 资金地址
CLOB_SIGNATURE_TYPE=auto                  # auto | 0 | 1 | 2 | 3(0 EOA / 1 POLY_PROXY / 2 GNOSIS_SAFE / 3 POLY_1271)
ALLOW_REAL=                               # 不设 = 拒绝生产主机
```

## 4. 数据流(完整生命周期)

```
① Rust 信号触发 → RiskState 通过 → SidecarBroker.place_buy(token_id, size, price)
② POST /order { token_id, size, price, tif:FOK, entry_ts }
③ sidecar:numeric 边界 → Executor.place_buy:
     get_order_book(token_id) 复核流动性 → 盘口价>price 或深度<size → 拒单(fail-closed,原因回写 missed_windows)
     主路径 = 限价单 FOK:create_order(OrderArgs{token_id, price, size, side=BUY}) + post_order(order, OrderType.FOK)
     (市场单 create_and_post_market_order 仅作备选,扫尾策略是限价扫单,不用市场单)
④ 返回 { order_id, status, filled_size, avg_price } → sidecar 写 live_orders → Rust 记 fill + OPEN
⑤ market_resolved → Rust 触发 POST /redeem/{condition_id} → RedemptionService:
     确认赢家(骨架期=CLOB /markets/{condition_id},复用现有 fetch_resolution_winner;
       链上双源确认 P1A-01 推迟到真实资金阶段)→ 确认持仓 → eligibility(赢家 token / neg-risk)
     → redeem 交易构造(骨架期对 mock 记录已构造+已签名,不上链)→ 上链确认(骨架期跳过)
     → 刷新 USDC → Rust 入账 PnL、关仓(sidecar 模式资金口径用真实/模拟余额)
⑥ 重启 → Rust 查 sidecar GET /open_orders → 对账未知订单 → 歧义标 OPEN 绝不重发
```

## 5. 错误处理与 fail-closed(P2 贯穿)

- sidecar 不可达 / DB 写失败 / 行情陈旧 / allowance 不足 / 盘口价已移动 → **全部拒单,不建仓**。
- FOK 零成交 → 视为无仓、不动资金。
- 崩溃于"提交成功但响应丢失"之间 → 启动对账;歧义订单标 OPEN,幂等不重发。
- 每个拒绝原因记录进 `missed_windows`(看板已有面板直接复用,原因带 `live-` 前缀)。

## 6. 测试(全部对 mock,不碰真钱)

- **Python pytest**:Executor↔MockClobServer 全接口;OrderTracker 状态迁移(FOK 零成交 /
  重启恢复 / 幂等);numeric 边界(拒 NaN/Inf、tick 量化);wallet 检测(proxy vs safe fixture);
  赎回全流程;**签名 known-answer**:同一订单与 py-clob-client-v2 自产签名逐字节比对(P1E-01)。
  覆盖率 ≥80%。
- **Rust**:async trait 不破坏 paper 行为;SidecarBroker↔mock HTTP 服务;不可达 fail-closed;
  config 解析。
- **集成**:`cargo run mode=sidecar` + sidecar 指向 MockClobServer,模拟一个 5m 窗口 →
  完整闭环(下单→成交→结算→赎回→余额)在 SQLite/看板验证。
- **可选**:Amoy 测试网真实协议验证(需测试钱包 + 领测试 USDC)。

## 7. 本次范围外(暂缓)

- 真实 Polygon 主网 redeem 广播 / 真实 allowance 授权交易(代码就绪,骨架期不执行)。
- P4 运营:部署 / 进程管理 / 告警 / 自动重启。
- Rust 全量 f64→Decimal 迁移(边界已处理;内部纸面记账不变,渐进做)。
- Clash 代理稳定性修复(用户操作:换节点 + 调大/关闭自动更新)。

## 8. 风险与缓解

| 风险 | 缓解 |
|---|---|
| py-clob-client-v2 在 Python 3.14 兼容性未知 | 骨架期先 `pip install py-clob-client-v2` 冒烟 + 锁定版本;失败则降级方案(旧 py-clob-client 或 Node SDK) |
| EIP-712 签名与生产规格偏差 | known-answer 交叉验证(v2 自产签名逐字节比对)+ 真实 API key 端到端验签(读接口,不下单) |
| 3s 入场窗跨进程延迟 | localhost HTTP sub-ms;策略低频(每 5 分钟最多 7 单);若实测超限再做进程内优化 |
| FOK 与纸面 partial-fill 行为差异 | 明确语义:FOK 全成或全撤;纸面 fill 截断仅限 paper 模式;文档标注 |
| 双进程运维复杂度 | 骨架期不做自动拉起;P4 统一进程管理;sidecar 无状态启动(状态全在 SQLite) |
