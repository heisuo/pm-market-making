# 第四篇：从 0 到 1 工程架构、回测风控与 Lighter 实战复盘

理解原理和策略之后，真正决定你能不能赚到钱、以及会不会一夜爆亏的，是**工程架构、严谨回测、硬风控底线，以及对策略生命周期的清醒判断**。

---

## 1. 生产级高频做市系统架构图

哪怕是一个用 Python / Rust 写的个人做市机器人，也应该严格分层，避免把行情、策略、订单状态和风控全揉在一个 `while True` 脚本里：

```mermaid
flowchart TD
    subgraph DataLayer["1. 行情采集与落盘层"]
        WS1["领先所 WebSocket<br/>(Binance L2 + Trades)"]
        WS2["目标所 WebSocket<br/>(L2 + 私有成交/订单流)"]
        REC["异步全量落盘<br/>(Parquet / ClickHouse)"]
        WS1 --> REC
        WS2 --> REC
    end

    subgraph StrategyLayer["2. 策略计算层（纯函数/无副作用）"]
        FP["公允价 & 动态基差引擎"]
        VOL["实时波动率 σ 估计"]
        INV["库存偏斜模型 (AS / GLFT)"]
        QT["目标报价生成 + 死区过滤"]
        WS1 --> FP
        WS2 --> FP
        WS2 --> VOL
        FP --> INV
        VOL --> INV
        INV --> QT
    end

    subgraph ExecutionLayer["3. 执行与风控网关"]
        RM["硬风控校验<br/>(仓位上限 / 偏离熔断 / Kill Switch)"]
        RL["限频预算调度器<br/>(撤单优先 + 应急额度预留)"]
        OMS["本地订单状态机 (OMS)<br/>+ 定时 REST 对账"]
        QT --> RM --> RL --> OMS
    end

    OMS -->|"下单 / 撤单"| EX["目标交易所 API"]
    EX -->|"成交回报 / 拒绝 / 仓位"| OMS
    OMS -->|"同步真实净库存 q"| INV
```

---

## 2. 订单状态机（OMS）：新手最容易写出致命 Bug 的地方

高频做市中，网络延迟和异步回报会导致极其诡异的并发状态（例如“撤单发出后，在途期间订单反而成交了”）。如果不维护严格的订单状态机，极易出现**重复下单、双倍仓位、幽灵挂单**。

```mermaid
stateDiagram-v2
    [*] --> PendingNew: 策略发送限价单
    PendingNew --> Open: 收到交易所 New 回报
    PendingNew --> Rejected: 报错 / 429限频 / PostOnly拒单
    PendingNew --> Filled: 下单即刻全部成交
    Open --> PartiallyFilled: 部分成交 (更新库存 q)
    PartiallyFilled --> PartiallyFilled: 继续部分成交
    Open --> PendingCancel: 策略发送撤单
    PartiallyFilled --> PendingCancel: 策略发送撤单
    PendingCancel --> Canceled: 撤单成功
    PendingCancel --> Filled: 撤单在途被毒流量打穿!
    Open --> Filled: 全部成交
    PartiallyFilled --> Filled: 剩余全部成交
    Rejected --> [*]
    Canceled --> [*]
    Filled --> [*]
```

> **工程铁律**：永远同时开启**本地状态机 + 每 10~30 秒一次 REST 全量对账**。一旦发现交易所存在本地未知的“孤儿挂单”，立刻撤销并报警。

---

## 3. 怎样搭建一个“不骗自己”的做市回测引擎？

nimer 在 Lighter 复盘中专门强调了一点：
> “把每一档盘口和每一笔成交都记录了下来，每个改动都在历史数据上回测。前后想了几十个‘天才想法’，**绝大多数都被回测干掉了**。”

为什么大多数新手写的回测都失效？因为他们忽略了下面 4 条高频回测铁律：

1. **必须用 L2 订单簿 + 逐笔成交（Trades）**，绝不能用 1 分钟 K 线；
2. **必须注入真实往返延迟**：比如测 Lighter 免费账户，发单和撤单都必须在时间戳上硬加 `200ms` 后才生效；
3. **必须模拟“撤单失败被抢跑”**：如果 `t` 时刻发了撤单，但在 `[t, t + 200ms]` 之间市场成交价打穿了你的挂单，回测必须判你**被动成交**，完整还原毒流量亏损；
4. **保守估计排队位置（Queue Position）**：同价位挂单默认排在队尾，只有累计主动成交量吃光你前面的挂单、或价格直接穿透你的价位时才算成交（推荐直接研究开源框架 `hftbacktest`）。

---

## 4. 上实盘前必须锁死的 5 条硬风控（生存底线）

| 序号 | 风控项 | 触发条件示例 | 强制动作 |
| :--- | :--- | :--- | :--- |
| 1 | **硬库存上限（Hard Inventory Cap）** | 单边仓位达到 `max_pos` | 立刻撤掉增仓侧所有挂单，只挂减仓侧；超 120% 强制市价减仓 |
| 2 | **断线保护（Dead Man's Switch）** | 行情 WebSocket 超过 2 秒无更新或断连 | 启用交易所原生 Cancel-on-Disconnect；本地同时停机全撤 |
| 3 | **基差/价格异常熔断** | 目标所与领先所价差偏离均值 > 5σ 或 1s 涨跌超 2% | 立刻撤掉双边挂单，冷静观察 10~30 秒防插针/预言机故障 |
| 4 | **日内最大亏损停机（Kill Switch）** | 日内净回撤触及账户权益 3%~5% | 一键全撤所有挂单、锁定程序禁止自动重启，推送报警 |
| 5 | **API 报错熔断** | 连续出现 429（限频）或 5xx 异常超 3 次 | 自动降频或暂停挂新单，保留剩余额度全部用于紧急撤单 |

---

## 5. 案例全景拆解：Lighter 三个月实战（从几千 U 到 23 亿美元成交额）

最后，我们把前文讨论的 nimer (`@nimberland001`) 在 Lighter RWA 永续合约上三个月的真实轨迹，放进做市生命周期框架中复盘一遍：

![做市红利生命周期与 Alpha 衰减（Lighter 三个月复盘）](images/08_mm_lifecycle_and_decay.png)

### 关键数据档案
* **起始资金**：几千美元（作者在评论区披露“记不太清，大概只有几千 u”）；
* **账户条件**：Lighter 免费标准账户（0 手续费、挂撤单 200ms 延迟、40 req/min 限频）；
* **三个月战绩**：累计成交超 **23 亿美元**、**270 万笔成交**、**99.9%** Maker 成交；9 月在单个标的上全月市占率 ~30%、最高单周 >40%、最高单日 >70%；10 月 15 日单日收益率峰值达 **32.856%**；
* **为何 3 个月后收手**：
  * 近 3 周活跃小资金免费做市账户从约 **70 个**激增至 **90 多个**；
  * 免费做市账户平均每百万美元成交利润从约 **11 美元**跌至 **6 美元**（不足 **0.1 bps**）；
  * 成交量最大的 **SPY** 上，免费账户最近一周整体已经是亏的；
  * 美股交易时段个股 **80%–90%** 的 Maker 成交被付费做市商拿走（且作者测算付费做市商在低延迟 Taker 侧也能反杀盈利）。

### 给新手的三条终极启发
1. **不要迷信“必须顶级基建才能入门”**：在早期低竞争的新兴市场（新 DEX、新上线的 RWA 永续合约），即便面对 200ms 延迟和 40 req/min 限频，只要把**库存模型、防守撤单、额度调度、全量回测**四件事做到极致，几千美元同样能打出惊人战绩；
2. **先做数据调研，再投入开发**：作者看到机会后的第一动作不是写交易机器人，而是先写数据采集脚本观察几天，确认已有免费账户稳定赚钱才动手；
3. **敬畏 Alpha 衰减，懂得急流勇退**：任何公开化的低门槛做市红利半衰期都极短（往往只有 1~3 个月）。盯紧全市场竞争账户数和每百万利润（USD/M），当边缘收益逼近 0.1 bps 且 Markout 恶化时，果断收手、保留利润、寻找下一个结构性机会。

---

## 6. 推荐经典学习资料

1. **市场微观结构圣经**：Larry Harris — *Trading and Exchanges: Market Microstructure for Practitioners*
2. **三大必读论文**：
   * Avellaneda & Stoikov (2008) — *High-frequency trading in a limit order book*
   * Guéant, Lehalle & Fernandez-Tapia (2013) — *Dealing with the inventory risk: a solution to the market making problem*
   * Stoikov (2018) — *The micro-price: a high-frequency estimator of future prices*
3. **系统进阶教材**：Cartea, Jaimungal & Penalva — *Algorithmic and High-Frequency Trading*
4. **开源工程参考**：
   * [Hummingbot](https://github.com/hummingbot/hummingbot)（理解做市框架、连接器与基础策略结构）
   * [hftbacktest](https://github.com/nkaz001/hftbacktest)（工业级订单簿队列与延迟回测引擎）
