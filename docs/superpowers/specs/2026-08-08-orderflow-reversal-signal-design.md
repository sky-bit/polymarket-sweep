# 订单流反转信号 + 6 路策略矩阵 设计

- 日期:2026-08-08
- 分支:`feat/dual-strategy-comeback`(继续)
- 前置:`2026-08-07-comeback-strategy-design.md`(comeback 基础)

## 1. 背景与动机

558 笔 A 策略结算数据证伪了 comeback 的"薄 edge":

- 净 PnL 随样本扩大单调衰退:+$68(305 笔)→ +$25 → +$19 → **−$93(558 笔)**。前期盈利是小样本幻觉。
- 时间线前后两半:基线前半 +$61 / 后半 **−$155**,胜率从 24% 掉到 18%,跌破 22.4% 盈亏平衡线。
- 唯一稳健的结构性信号是**方向不对称**:up 方向全程 +$33(胜率 23%),down 方向 −$125(胜率 19%)。up/down 入场价分布相同(均值 0.222),非价格深度所致,是方向本身。
- 稳健亏损来源(前后两半都亏):down 方向、T1($5 深跌下注,4.3% 胜率)、XRP(−$74,16% 胜率)、SOL(−$40)、price<0.15 死区。

comeback 根本瓶颈是无时机选择:每期跌破阈值就无脑买,赌反弹。**本设计用订单流/盘口深度信号做反转确认,只在"有买盘支撑 + 价格企稳"时才买**,并用 6 路并行矩阵科学度量该信号增量。

## 2. 目标

1. 新增**订单流反转信号**(L2 盘口深度 + 中间价时序动量),作为 comeback 买入确认门。
2. 重构为 **6 路并行策略矩阵**,隔离"订单流门 / 下单方式 / 品种"三变量效果。
3. 落地**止血基线**(下架 XRP/SOL、只买 up、砍 T1 与深跌死区、删 B)。
4. paper 模式前向验证(无历史深度数据,不能回测)。

## 3. 非目标

- **不设止损**:daily_stop=0,无连亏止损,模拟期纯观察。
- **不回测**:历史只存 `winner_lowest_ask`,无深度/中间价时序。
- **不实盘**:`broker.mode=paper`。
- **不动扫尾策略**:已结构性禁用。
- **不解决 WSS 代理断连**:属代理侧(换 Clash 节点),不阻塞本设计但影响数据积累速率。

## 4. 止血基线(6 路全部共享)

保证对比只隔离"订单流门"和"下单方式"两变量,止血项对所有策略一致:

| 止血项 | 实现 | 依据 |
|---|---|---|
| 下架 XRP/SOL | `underlyings = ["btc","eth"]` | XRP −$74 / SOL −$40 |
| 只买 up | comeback 分支仅 `outcome=="up"` 交易;down 仍 `update_lowest`(阈值需 winner 视角)但不买 | up +$33 / down −$125 |
| 砍 T1 + 深跌死区 | 新增 `min_entry_price=0.15`,`best_ask<0.15` → Skip | T1 胜率 4.3%,<0.15 区间几乎 0 胜 |
| 删 B | 移除 TWAP 反转门分支及 marker CMB | 71849 次拦截 1 成交,饿死;TWAP 用底层价格语义错配 |

## 5. 策略矩阵(6 路并行 paper)

| marker | 信号 | 品种 | 下单 | 作用 |
|---|---|---|---|---|
| `CMA` | 纯 comeback(无门) | BTC+ETH | USDC | baseline:度量订单流门增量(USDC 侧) |
| `CMAS` | 纯 comeback(无门) | BTC+ETH | 股数 | baseline:度量订单流门增量(股数侧) |
| `CMCB` | comeback + 订单流门 | BTC | USDC | 订单流门在 BTC(USDC) |
| `CMCE` | comeback + 订单流门 | ETH | USDC | 订单流门在 ETH(USDC) |
| `CMCBS` | comeback + 订单流门 | BTC | 股数 | 下单方式对比(BTC) |
| `CMCES` | comeback + 订单流门 | ETH | 股数 | 下单方式对比(ETH) |

对照关系闭合:
- **订单流门增量**:CMCB/CMCE vs CMA(USDC);CMCBS/CMCES vs CMAS(股数)
- **下单方式增量**:CMA vs CMAS(无门);CMCB vs CMCBS、CMCE vs CMCES(有门)
- **品种**:BTC vs ETH

### 5.1 独立 cash pool

6 路各自独立 `PaperBroker` 实例,各 $10000 起算,权益曲线完全隔离。理由:共享 pool 会一路大亏拖累其他路可用现金、扭曲对比;独立 pool 让每路 PnL 纯粹反映自身策略。

### 5.2 归因与幂等

- `sim_pnl.strategy` 列存 6 个 tag(`A`/`AS`/`CB`/`CE`/`CBS`/`CES`),沿用现有 A/B 归因机制扩展。
- 幂等:每路独立 `cb_trig` 集合,key = `(window_end, underlying, marker)`。重启按 `sim_fills.side` 前缀精确恢复各路已触发组合。
- `bought: HashMap<asset_id, Vec<(size, price, ts, tag)>>` 已 Vec 化,settle 循环按 tag 分别结算。
- PnL 公式不变:win +(1−p)×s / loss −p×s(s=stake;股数档 s=size×price)。

## 6. 订单流反转信号(核心,新文件 `rust/src/orderflow.rs`)

当 up token 的 `best_ask` 跌破 comeback 阈值时,C 策略(CMCB/CMCE/CMCBS/CMCES)检查**两条件都满足**才确认反转、放行买入;A/AS 不查此门。

### 6.1 数据基础:OrderBook 扩展

`ws/market.rs` 的 `book` 事件已推送完整 bids/asks 数组,目前只提取 top-of-book。扩展 `OrderBook`:

```rust
pub struct OrderBook {
    pub best_bid: f64,
    pub best_ask: Option<f64>,
    pub best_ask_size: f64,
    // 新增:前 N 档累计深度(从 book 事件的完整 bids/asks 计算)
    pub cum_bid_depth: f64,   // Σ bid_size, 价格最高的前 N 档
    pub cum_ask_depth: f64,   // Σ ask_size, 价格最低的前 N 档
}
```

解析处(market.rs `book` 分支)累计前 `n_levels`(默认 5)档 size 填入。N 档=按价格优先取最优 N 档(bids 取最高 N 档,asks 取最低 N 档)。

### 6.2 中间价时序窗口

每 asset 维护一个 ring buffer 存最近 K 个 `mid = (best_bid+best_ask)/2`。新文件 `orderflow.rs`:

```rust
pub struct MidRingBuffer { buf: VecDeque<f64>, cap: usize }
impl MidRingBuffer {
    pub fn new(cap: usize) -> Self;
    pub fn push(&mut self, mid: f64);
    pub fn len(&self) -> usize;
    /// 后半段均值 − 前半段均值(样本不足 cap 返回 None)
    pub fn momentum(&self) -> Option<f64>;
}
```

### 6.3 反转判定(纯函数,可单测)

```rust
pub struct OrderFlowCfg {
    pub theta_depth: f64,   // 深度失衡阈值,默认 1.5
    pub n_levels: usize,    // 累计档数,默认 5
    pub mid_window: usize,  // 中间价窗口,默认 10
    pub mid_eps: f64,       // 动量正向容差,默认 0.0
}

/// 两条件 AND,fail-closed(任一不满足 → None 带 reason)。
pub enum ReversalDecision { Confirmed, NoDepth(f64), NoMomentum(f64) }

pub fn reversal_confirmed(
    book: &OrderBook,
    mids: &MidRingBuffer,
    cfg: &OrderFlowCfg,
) -> ReversalDecision
```

逻辑:
1. **深度失衡**:`book.cum_bid_depth / book.cum_ask_depth > theta_depth` → 买盘挂单厚度显著大于卖盘,下方有支撑。不满足 → `NoDepth(ratio)`。
2. **中间价动量**:`mids.momentum() > mid_eps`(后半段均值 > 前半段均值)→ 价格重心止跌回升。样本不足或非正 → `NoMomentum(diff)`。

两条件都满足 → `Confirmed`。

参数首版保守(theta_depth=1.5 / n_levels=5 / mid_window=10 / mid_eps=0.0),无回测靠前向数据调。

## 7. 按股数下单

`broker/mod.rs` trait 加 `place_buy_shares(asset, shares, price, available_size)`,`paper.rs` 实现:固定股数,成本 = `shares × price`。

- **股数分档**:镜像 USDC 档 $5/$3/$1 成本结构,按各档中间价换算且 ≥5 股 → **T1=50 股 / T2=15 股 / T3=5 股**(50@0.10≈$5、15@0.20=$3、5@0.30=$1.5≈$1)。T1 因 `min_entry_price=0.15` 止血实际不触发,保留定义对称。
- **≥5 股约束**(与实盘一致):实际成交股数 <5 → 撤单回滚现金,不计幂等(下个 book 事件重试),记 `CMCS_SKIP_<min 5>`。
- paper 模式强制 ≥5 股,否则验证的下单方式在实盘失真。
- USDC 路径(CMA/CMCB/CMCE)沿用 `place_buy_stake`(C1 语义修复保留)。

## 8. 代码改动清单

| 文件 | 改动 |
|---|---|
| `rust/src/orderflow.rs`(新) | `MidRingBuffer` + `reversal_confirmed` 纯函数 + 单测 |
| `rust/src/ws/market.rs` | `OrderBook` 加 `cum_bid_depth`/`cum_ask_depth`;`book` 解析累计前 N 档 |
| `rust/src/main.rs` | 删 B 分支;comeback 分支重构为 6 路矩阵分发;每 asset 维护 `MidRingBuffer`;止血过滤(up-only / min_entry);6 个独立 PaperBroker;marker CMA/CMAS/CMCB/CMCE/CMCBS/CMCES |
| `rust/src/broker/mod.rs` | trait 加 `place_buy_shares` |
| `rust/src/broker/paper.rs` | `place_buy_shares` 实现 + ≥5 股约束 |
| `rust/src/config.rs` | `[comeback]` 加 `min_entry_price`、`t1/t2/t3_shares`;`[orderflow]` 段(enabled/theta_depth/n_levels/mid_window/mid_eps);矩阵品种开关;`validate()` 扩展 |
| `rust/src/store.rs` | 幂等恢复按 marker 前缀(CMAS/CB/CE/CBS/CES);sim_pnl strategy 5→6 tag |
| `rust/src/comeback.rs` | `decide_buy`/`tier_size` 接受 `min_entry_price` 过滤;股数档映射函数 `shares_for_tier` |
| `python/dashboard/app.py` + `comeback.html` | 6 路对比表/双维度权益曲线/订单流门控统计 |

## 9. 验证(无回测,前向 paper 灰度)

- 6 路并行跑,用 CMA/CMAS 作 baseline。
- **判据**(积累 ≥100 笔/路后):
  - 订单流门增量:CMCB/CMCE 胜率/期望 > CMA;CMCBS/CMCES > CMAS
  - 下单方式:CMC*S vs CMC* 的 PnL/胜率差
  - 品种:BTC vs ETH 在同信号同下单下的差
- 反转信号参数首版保守,靠前向数据调。**有 baseline 才知道调参是否有效**——这正是选 6 路而非直接替换的原因。

## 10. 风险与约束

- **样本稀疏**:6 路分摊 + 订单流门更严格,C 路成交少,验证需耐心积累。
- **WSS 断连**:代理侧未解决,数据积累可能中断(用户换节点)。
- **无回测**:参数选择无离线依据,首版保守 + 前向调,存在过拟合风险(靠 6 路 baseline 对照缓解)。
- **股数档 vs USDC 档成本不严格等价**:仅在档中间价近似,低价/高价端会偏离,但正是这种偏离是"下单方式"变量的研究对象。
