# 高频量化做市（HFT Market Making）可视化入门手册

本目录是一个面向**量化做市新手**的图解教程与仿真实验区，结合 nimer 在 Lighter（200ms 延迟、40 req/min 限频）三个月实战复盘的真实经验，用 **8 张高分辨率矢量图（SVG） + 多张 Mermaid 架构/时序图 + 可复现 Python 仿真脚本**，帮你从零建立高频做市的完整认知框架。

---

## 一、推荐阅读顺序与文档目录

| 章节 | 文件路径 | 核心内容 | 内嵌图表 |
| :--- | :--- | :--- | :--- |
| **第 1 篇** | [01-基本原理与微观结构.md](docs/01-基本原理与微观结构.md) | 订单簿、Maker/Taker、买卖价差、毒流量、库存风险与 Markout 诊断 | 图 1、图 2、图 3 + 做市闭环图 |
| **第 2 篇** | [02-核心数学模型-AS与库存管理.md](docs/02-核心数学模型-AS与库存管理.md) | Avellaneda-Stoikov 公式直觉、GLFT 稳态改写、真实仿真对比 | 图 4、图 5 + 参数调优对照 |
| **第 3 篇** | [03-六大常用做市策略详解.md](docs/03-六大常用做市策略详解.md) | 纯库存、Lead-Lag、跨所对冲、微观 Alpha、防守型限频调度、返佣策略 | 图 6、图 7 + 策略选型树 & 对冲时序图 |
| **第 4 篇** | [04-从0到1工程架构与Lighter实战复盘.md](docs/04-从0到1工程架构与Lighter实战复盘.md) | 完整系统架构、订单状态机、带延迟回测、5 条硬风控、Lighter 复盘拆解 | 图 8 + 系统架构图 & OMS 状态机 |
| **第 5 篇（实证）** | [05-30天真实盘口回测分析报告-Polymarket与Predictfun.md](docs/05-30天真实盘口回测分析报告-Polymarket与Predictfun.md) | 30 天 9.75 GB 真实数据 + `pm-hftbacktest` 基础模型（M1–M6）回测与消融诊断 | 实证图 1–6（`docs/images/bt_*.png`） |
| **第 6 篇（正收益策略）** | [06-正收益预测市场做市策略设计与30天盲测报告.md](docs/06-正收益预测市场做市策略设计与30天盲测报告.md) | Binance 50ms Lead-Lag + 二元 Gamma 自适应 + Pure Maker TTL / Taker-to-Maker 30 天 IS vs OOS 盲测 | V3 实证图 1–4（`docs/images/v3_*.png`） |
| **第 7 篇（100% 全量）** | [07-30天100%全量无抽样回测报告.md](docs/07-30天100%全量无抽样回测报告.md) | 零抽样全量 5,742 场（`btc-15m` 2,871 场 + `sol-15m` 2,871 场）、阿姆斯特丹/都柏林跨洋分腿延迟与 Taker Hold 压测 | 全量实证图 1–4（`docs/images/full30d_*.png`） |
| **第 8 篇（实盘计划书）** | [08-S6实盘架构与工程落地计划书.md](docs/08-S6实盘架构与工程落地计划书.md) | `S6` 生产级 Rust 架构、都柏林合规机房、6 项延迟探针（T1–T6）、8 道硬风控、真实 Deribit/Coinbase L1 验证与四阶段灰度路线 | 系统拓扑图 & 实证图 5 |
| **第 9 篇（半年全量）** | [09-半年183天17558场全量回测与V4.1机制自适应报告.md](docs/09-半年183天17558场全量回测与V4.1机制自适应报告.md) | 半年 183 天 17,558 场零抽样全量压测、8~9 月盘口提速风暴法医复盘、V4.1 自适应波动率 + 8h 因果门控把回撤砍掉 96% | 半年实证图 1–3（`docs/images/m6_*.png`） |
| **第 10 篇（服务器实测）** | [10-爱尔兰95x服务器Phase0实测验收报告.md](docs/10-爱尔兰95x服务器Phase0实测验收报告.md) | 爱尔兰 9950X 服务器（`83.138.13.67`）T1–T5a 实测验收、522 万条真流多所领先验证、Rust 探针部署与合规核验 | 实测图 1–2（`docs/images/ie_server_phase0_*.png`） |
| **全景图谱** | [visual_handbook.html](visual_handbook.html) | 双击用浏览器直接打开，一页式浏览全部 8 张高清矢量图与要点总结 | 全部 8 张 SVG |

---

## 二、8 张核心矢量图一览

1. **订单簿结构与微价格**：[charts/01_orderbook_and_spread.svg](charts/01_orderbook_and_spread.svg)
2. **200ms 延迟下毒流量收割全过程**：[charts/02_adverse_selection_200ms.svg](charts/02_adverse_selection_200ms.svg)
3. **健康做市 vs 毒流量 vs 返佣型的 Markout 曲线**：[charts/03_markout_curves.svg](charts/03_markout_curves.svg)
4. **Avellaneda-Stoikov：库存偏斜（Skew）与波动率价差（Spread）**：[charts/04_as_inventory_skew.svg](charts/04_as_inventory_skew.svg)
5. **蒙特卡洛真实仿真：纯对称挂单 vs AS 库存偏斜策略**：[charts/05_as_simulation_comparison.svg](charts/05_as_simulation_comparison.svg)
6. **跨市场 Lead-Lag（Binance 灯塔 vs Lighter 跟随）动态报价**：[charts/06_lead_lag_strategy.svg](charts/06_lead_lag_strategy.svg)
7. **40 req/min 限频预算管理（死区过滤 + 应急额度预留）**：[charts/07_rate_limit_budgeting.svg](charts/07_rate_limit_budgeting.svg)
8. **做市红利生命周期与 Alpha 衰减（Lighter 三个月内卷复盘）**：[charts/08_mm_lifecycle_and_decay.svg](charts/08_mm_lifecycle_and_decay.svg)

---

## 三、自己动手改参数重跑仿真

所有图表均由零外部依赖的纯 Python 脚本 [scripts/generate_charts.py](scripts/generate_charts.py) 生成。你可以直接修改脚本里的参数（例如风险厌恶系数 `gamma`、波动率 `sigma`、价差 `base_half_spread` 或库存偏斜系数 `skew`），运行下方命令即可实时刷新图表：

```powershell
python scripts/generate_charts.py
python scripts/render_pngs.py
```

*(其中 `generate_charts.py` 生成 `charts/*.svg` 矢量源图，`render_pngs.py` 自动导出 2x 高清 `docs/images/*.png` 供所有 Markdown 预览器直接显示。)*

---

## 四、学习地图总览

```mermaid
flowchart LR
    S1["1. 读懂盘口与毒流量<br/>(Spread / Toxic Flow / Markout)"] --> S2["2. 掌握库存数学模型<br/>(Avellaneda-Stoikov / Skew)"]
    S2 --> S3["3. 选择匹配条件的策略<br/>(Lead-Lag / 限频防守 / 跨所对冲)"]
    S3 --> S4["4. 采集 L2+Trades 数据<br/>搭建带延迟回测引擎"]
    S4 --> S5["5. 小资金实盘校准<br/>盯紧 Markout 与生命周期衰减"]
```
