# Polymarket BTC-15m 高频 Lead-Lag 做市研究与 Rust 实盘引擎

本项目聚焦 **Polymarket 15 分钟二元预测市场（`btc-15m` / `sol-15m`）** 的跨所 Lead-Lag 微观结构研究、全量盘口零抽样回测验证，以及基于 Rust 实现的低延迟生产级实盘引擎（`live_s6_rust`）。

---

## 一、核心策略与实盘架构（V4.1）

- **单灯塔低延迟公平价定价**：以 Deribit `BTC-PERPETUAL` L1 为核心灯塔信号，结合 5 秒实时动态波动率估计与二元期权 Delta 映射计算 Polymarket 公允价，并叠加 250ms / 500ms 短窗口动量项与波动率自适应机制门控。
- **双币零做空执行闭环（Taker-to-Maker）**：
  - 开仓侧采用宽点差过滤（`Max3c`）、`DynL1_50%` 盘口深度自适应下单量与到期倒计时禁开仓窗口；看多/看空信号分别映射到 `Up` / `Down` Token 执行 `FAK` 吃单；
  - 成交后即时挂出 0% 手续费 `GTX` Post-Only 止盈单（基准目标 `+1.8¢`，并随盘口变化、700ms 反向防护盾 `shield` 与超时机制动态收敛）。
- **生产级 Rust 实盘引擎（`live_s6_rust/`）**：
  - 原生实现 Polymarket **CLOB V2 + `POLY_1271`（Solady ERC-7739）** 签名、整数精度金额换算与 `rustls` HTTP/2 + 独立 Tokio WebSocket 通道（零 OpenSSL 依赖）；
  - 内置 R1–R8 硬风控熔断（单日回撤上限、行情/用户流断流自动全撤、15m 换场保护、`pUSD` 余额与链上结算退避、`.session.lock` 脏退出保护）；
  - 内置非阻塞 **PushPlus App 推送**（启停汇报、每小时盈亏简报、熔断与异常人工介入告警）。

---

## 二、研究与实证报告目录

| 编号 | 报告文件 | 核心内容 | 关键实证图表 |
| :--- | :--- | :--- | :--- |
| **05** | [05-30天真实盘口回测分析报告-Polymarket与Predictfun.md](docs/05-30天真实盘口回测分析报告-Polymarket与Predictfun.md) | 30 天真实盘口数据 + `pm-hftbacktest` 基础做市模型（M1–M6）回测与毒流量消融诊断 | `docs/images/bt_*.png` |
| **06** | [06-正收益预测市场做市策略设计与30天盲测报告.md](docs/06-正收益预测市场做市策略设计与30天盲测报告.md) | 跨所 Lead-Lag + 二元 Gamma 自适应 + Pure Maker TTL / Taker-to-Maker 30 天 IS vs OOS 盲测 | `docs/images/v3_*.png` |
| **07** | [07-30天100%全量无抽样回测报告.md](docs/07-30天100%全量无抽样回测报告.md) | 零抽样全量 5,742 场（`btc-15m` + `sol-15m`）、欧洲跨机房分腿延迟与 Taker Hold 压测 | `docs/images/full30d_*.png` |
| **08** | [08-S6实盘架构与工程落地计划书.md](docs/08-S6实盘架构与工程落地计划书.md) | `S6` 生产级 Rust 系统拓扑、T1–T6 延迟验收口径、R1–R8 硬风控、真实多所 L1 校准与四阶段灰度方案 | `docs/images/full30d_05_*.png` |
| **09** | [09-半年183天17558场全量回测与V4.1机制自适应报告.md](docs/09-半年183天17558场全量回测与V4.1机制自适应报告.md) | 半年 183 天 17,558 场零抽样全量回测、盘口提速风暴复盘与 V4.1 自适应机制门控（回撤降幅 96%） | `docs/images/m6_*.png` |
| **10** | [10-爱尔兰95x服务器Phase0实测验收报告.md](docs/10-爱尔兰95x服务器Phase0实测验收报告.md) | 爱尔兰 9950X 节点 T1–T5a 实测验收、522 万条实时流多所领先验证、Rust 探针部署与合规核验 | `docs/images/ie_server_phase0_*.png` |
| **11** | [11-瑞士苏黎世AWS服务器Phase0实测验收报告.md](docs/11-瑞士苏黎世AWS服务器Phase0实测验收报告.md) | 瑞士苏黎世 AWS 节点 960 秒 Phase 0 验收、爱尔兰头对头延迟对比、50ms 因果回放与节点评估 | `docs/images/ch_server_phase0_*.png` |

---

## 三、项目目录结构

```text
.
├── docs/                                # 实证研究、全量回测、架构设计与服务器验收报告（05–11）
│   └── images/                          # 回测权益、容量曲线与 Phase 0 延迟图表
├── live_s6_rust/                        # 生产级 Rust 实盘与探针引擎（详见 live_s6_rust/README.md）
│   ├── Cargo.toml / Cargo.lock
│   ├── SPEC.md / LIVE_SPEC.md           # Phase 0 探针与 V4.1 实盘引擎工程规格书
│   └── src/
│       ├── main.rs                      # CLI 入口（bench-sign / bench-rest / probe-ws / auth-probe / live-trade / notify-test）
│       ├── clob_auth.rs                 # CLOB V2 EIP-712 + POLY_1271（ERC-7739）签名与 L2 HMAC 鉴权
│       ├── strategy_v41.rs              # V4.1 确定性状态机、动态波动率与止盈定价核心
│       ├── oms.rs                       # CLOB V2 订单管理、提交/撤单与状态对账
│       ├── live_feeds.rs                # Deribit L1 / Poly Market L2 / Poly User 独立 WebSocket 通道
│       ├── live_ledger.rs               # 幂等成交账本、手续费与持仓/日内风控核算
│       ├── live_runner.rs               # 主事件循环、R1–R8 熔断与换场调度
│       ├── live_audit.rs                # 阻塞式 CSV/JSON 审计落盘与 .session.lock 保护
│       ├── notify.rs                    # PushPlus App 非阻塞告警与每小时简报
│       └── ...                          # Phase 0 基准测试、影子回放与 Gamma 市场发现
└── scripts/                             # Python 回测、容量压测、执行消融与图表生成脚本
    ├── run_6m_full_unsampled.py         # 183 天全量无抽样回测入口
    ├── run_v41_adaptive_6m.py           # V4.1 机制自适应回测
    ├── backtest_true_capacity_deribit38d.py  # 38 天真实 Deribit L1 深度容量曲线
    ├── ablate_live_exec_v42.py          # 实盘微资金（5/8/15）执行机制与 2s 结算锁消融
    └── ...                              # 数据下载、信号诊断与 Phase 0 数据分析脚本
```

---

## 四、Rust 引擎快速开始

完整参数说明与运维手册请阅读 [live_s6_rust/README.md](live_s6_rust/README.md) 与 [live_s6_rust/LIVE_SPEC.md](live_s6_rust/LIVE_SPEC.md)。

```bash
cd live_s6_rust

# 1. 运行全套单元、签名黄金向量与协议测试（64 项）
cargo test --locked

# 2. 编译 Release 版本（纯 rustls，无需 OpenSSL）
cargo build --release --locked

# 3. 无资金风险 Paper 模拟盘（默认无需 API 凭证）
./target/release/poly_s6_probe live-trade --duration-sec 900 --out-dir ./paper_out

# 4. 验证 PushPlus App 通知通道（需设置环境变量 PUSHPLUS_TOKEN）
./target/release/poly_s6_probe notify-test

# 5. 实盘鉴权自检与启动（需注入 POLY_PRIVATE_KEY / POLY_API_* / POLY_FUNDER 等环境变量）
./target/release/poly_s6_probe auth-probe
./target/release/poly_s6_probe live-trade --paper=false --duration-sec 86400 --out-dir ./live_out
```

> **安全提示**：所有交易私钥、CLOB API 凭证、钱包地址与 PushPlus Token 仅通过运行时环境变量或本地 `.env`（已加入 `.gitignore`）注入，请勿写入代码或提交至仓库。实盘运行前务必使用独立小资金账户完成 `auth-probe` 验证，并在异常退出后检查 `.session.lock` 与账户挂单状态。
