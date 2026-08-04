# Polymarket 扫尾机器人 · 实盘切换检查清单

> 合并自:外部实盘分析(P0/P1)+ 本会话审查与实盘调试发现。
> 状态:✅=已完成(已实现并验证)| 🔶=部分/设计中 | ⬜=未开始
> 工作量:粗略开发者-日。顺序即推进优先级。

## 0. 总览

**当前定位**:纸面交易原型已成熟(策略/信号/风控/结算/容错全部验证),**实盘切换的主要缺口在执行层(LiveBroker 下单路径为零)+ 安全层(fail-closed)+ 模拟盘盈亏可信度**。

**切换实盘前置硬性条件**:
- ✅ 策略信号、入场时机、价格门(0.99/0.999)、单边限制、风控(daily_stop/cooldown/限仓)、深度截断
- ✅ 网络容错:心跳 / 断连重连 / 数据新鲜度看门狗(120s 强制重连)
- ✅ 纸面结算正确(含 4 次修复:market_resolved 解析、settle_cash、price gate、单边)
- ⬜ 执行层(LiveBroker 真实下单)— **当前是 stub**
- ⬜ 安全层(fail-closed)— 未建
- ⬜ 运营层(账号/资金/代理稳定/部署)— 未配

---

## Phase 0 · 模拟盘可信度(先让盈亏真实,再谈实盘)

| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P0-01 | 孤儿结算恢复 | 断连错过的 `market_resolved` 不再盲目退款,改为结算窗过期后查 CLOB `/markets/{condition_id}` 补真实结果(赢+size/输+0/查不到退款) | 0.5d | ✅ |
| P0-02 | 权益曲线买入点入账 | 买入扣现金也记入 sim_pnl,消除看板权益曲线毛刺 | 0.25d | ✅ |
| P0-03 | 重启状态恢复 | positions/risk(daily_pnl/cooldown)持久化到 DB,重启重建;OPEN 行存在但恢复失败 → fail closed 停开仓 | 1d | ✅ |
| P0-04 | kill switch | STOP 文件 + Ctrl+C,触发后保存风控快照并优雅退出 | 0.5d | ✅ |

## Phase 1 · 执行层(最大缺口,约占切换工作量 60%)

### 1A 结算与赎回链(实盘资金闭环)
| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P1A-01 | 市场结果确认 | 结算后确认最终赢家(chain/gamma 双源) | 0.5d | ⬜ |
| P1A-02 | 链上持仓确认 | 确认钱包实际持有的 outcome token 数量 | 0.5d | ⬜ |
| P1A-03 | redeem eligibility | 判定可赎回资格(winning token / neg-risk 规则) | 0.5d | ⬜ |
| P1A-04 | redeem 交易 | 构造并签名 redeem 交易(Exchange / NegRiskAdapter) | 1d | ⬜ |
| P1A-05 | receipt 确认 | 等待并确认 redeem 上链成功 | 0.5d | ⬜ |
| P1A-06 | 余额刷新 | 刷新 USDC / token 余额 | 0.25d | ⬜ |
| P1A-07 | 本地账本关闭 | RedemptionService REDEEMED 终态 | 0.25d | 🔶 骨架 |

### 1B 订单生命周期与异常恢复
| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P1B-01 | post_order 延迟成交 | sidecar OrderTracker 对账(fetch /data/order) | 0.5d | 🔶 骨架已建,实盘待验 |
| P1B-02 | FOK 零成交确认 | FOK 未成交的最终状态确认 | 0.25d | ⬜ |
| P1B-03 | FAK 部分成交终态 | OrderTracker PARTIAL→REDEEMED/CANCELLED | 0.5d | 🔶 |
| P1B-04 | GTD 到期处理 | 到期订单清理 | 0.25d | ⬜ |
| P1B-05 | 崩溃后 pending 恢复 | ReconciliationService.reconcile_startup:get_order / get_open_orders(asset_id) 采纳真实状态;歧义无单 → REFUNDED | 1d | 🔶 骨架已建(2026-08-05) |
| P1B-06 | 远程未知订单 | reconcile_remote 全量 open orders 告警 | 0.5d | 🔶 骨架已建,告警落库待做 |
| P1B-07 | 取消结果确认 | cancel 的最终确认 | 0.25d | ⬜ |
| P1B-08 | 防重复下单 | OrderTracker 幂等 + 409 | 0.5d | ✅ 骨架 |

### 1C 钱包与 Approval(非 EOA 支持)
| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P1C-01 | EOA allowance 查询 | USDC / ERC-1155 approval 查询 | 0.5d | ⬜ |
| P1C-02 | funder 合约代码检查 | 非 EOA:检查 funder 合约代码 | 0.5d | ⬜ |
| P1C-03 | funder-signer 关系检查 | 校验 funder 与 signer 的账户关系 | 0.5d | ⬜ |
| P1C-04 | Proxy/Safe/ERC-1271 approval | 非 EOA 资金账户完整 approval 验证 | 1d | ⬜ |
| P1C-05 | signature_type 一致性 | 确认 SDK signature_type 与账户类型一致 | 0.25d | ⬜ |

### 1D 数值安全(金额类型)
| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P1D-01 | Decimal 边界 | numeric.to_decimal 拒 NaN/Inf + tick 量化 | 1d | 🔶 边界已做,内部 f64 待渐进 |
| P1D-02 | 价格 tick quantization | 明确 tick 量化对齐 | 0.5d | ⬜ |
| P1D-03 | size quantization | 明确尺寸量化 | 0.25d | ⬜ |
| P1D-04 | 费用/成交成本计算 | 明确 taker/maker 费率与滑点模型 | 0.5d | ⬜ |

### 1E 认证与签名
| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P1E-01 | 签名 known-answer | 真实 SDK wire probe + FakeClient 对齐 | 0.5d | 🔶 骨架 |
| P1E-02 | EIP-712 订单签名 | alloy 实现 Order 签名(注意 alloy mnemonic feature 被 yank,需重新解决) | 1d | ⬜ |

## Phase 2 · 安全层(fail-closed)

| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P2-01 | 行情陈旧拒单 | sidecar 盘口复核拒单 | 0.5d | 🔶 骨架 |
| P2-02 | DB 写失败停 | 事务失败 → 停止并告警 | 0.25d | 🔶 事务有,停机缺 |
| P2-03 | 余额不足停 | 余额不足 → 拒绝下单 | 0.25d | ⬜ |
| P2-04 | 协议不确定停 | fail-closed 双联锁 | 0.25d | ✅ 骨架 |

## Phase 3 · 验证层

| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P3-01 | 协议级集成测试 | 订单生命周期(下单→成交→结算→赎回→幂等→账本关闭) | 1-2d | 🔶 mock 端到端已建,真实 CLOB 待验 |
| P3-02 | 小额沙盒验证 | 最小额度真实资金跑通 | 0.5-1d | ⬜ |

## Phase 4 · 运营层

| ID | 项 | 描述 | 工作量 | 状态 |
|---|---|---|---|---|
| P4-01 | 账号与资金 | Polymarket 账号 + 代理钱包 + API key + Polygon USDC | 0.5d | ⬜ |
| P4-02 | 代理稳定 | 换节点 / 调 Clash 更新间隔(当前香港Z02 每 2-3 分钟断) | 0.5d | 🔶 需用户操作 |
| P4-03 | 长期部署 | 进程管理 / 日志 / 告警 / 自动重启 | 1d | ⬜ |
| P4-04 | 干净样本积累 | 模拟盘连续跑几天,验证盈亏分布对得上回测(实盘前先做) | 持续 | 🔶 |

---

## 依赖关系

```
Phase 0(盈亏可信) → Phase 1A/1B(执行核心) → Phase 1C/1D/1E(钱包/数值/签名)
                                                       ↓
Phase 2(fail-closed 贯穿) ←──── 所有下单路径必须带
Phase 3(集成测试依赖 Phase 1 全部) → Phase 4(运营,依赖账号/资金)
```

- **P1B(订单生命周期)** 是所有下单/撤单路径的前提,防止未知状态。
- **P1A(结算赎回)** 依赖 P1E-02(EIP-712 签名)+ P1C(钱包 approval)。
- **P1D(数值安全)** 可在执行层落地时渐进做,不必前置阻塞。

## 策略增强:TWAP 翻转预警门(2026-08-05 已建,🔶 待实盘调参)

扫尾"极端翻转"(1/58 翻盘)的领先指标门:`python/executor/twap.py`(polymarket-client
`prices.crypto.chainlink.twap` 30s/60s 实时流)+ `rust/src/twap.rs`(`gate_allow` 纯函数,
favorite=Down 时 `twap30>twap60+ε` 或穿回开盘 → 跳过)。fail-closed。启用:
`[twap] enabled=true` 且先起 `PYTHONPATH=python python -m executor.twap`。**待实盘调 ε**(默认 0.05%)。

## 预估总工作量

**约 10-14 个开发者-日**(Phase 0 约 2.5d + Phase 1 约 8-9d + Phase 3 约 1.5-3d + Phase 4 约 2d,Phase 2 部分与 Phase 0 重叠)。

## 推进建议

1. 先做 **Phase 0**(1-2 天):让模拟盘盈亏真实可信 + fail-closed + kill switch
2. 同时 **P4-02 代理稳定**(你操作):换节点/调更新间隔
3. 再启动 **Phase 1A 结算赎回链**(模拟链上流程 → 真实链上)
4. 随后 1B/1C/1E 并行,1D 渐进
5. 全部完成后进 Phase 3 集成测试 + 小额沙盒,最后 Phase 4 上线
