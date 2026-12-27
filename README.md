# AlphaForge

> **国内商品期货 AI 因子挖掘工厂 & 工业级 CTA 量化交易系统**
>
> *Offline AI Alpha Discovery × Strict Statistical Gates × Deterministic Quantitative Execution*

---

## 一、核心设计哲学

**AlphaForge** 是一套面向国内合法合规商品期货市场（SHFE / DCE / CZCE / INE / GFEX）的 **“量化 + AI”混合系统**，专为 **中小资金（10 万人民币起步，可无缝平滑扩展至百万级）** 的工业化实盘落地而设计。

它与传统“让 LLM 逐根 K 线看图下单”的玩具方案有本质区别：

1. **AI 离线研究与季度进化，实盘 100% 确定性执行**
   - 离线阶段：由 **Alpha-GPT 因子挖掘工厂** 按季度结合截至决策日（`≤ as_of_date`）的宏观与产业情境资讯及上季度盲跑归因，提出具备商品经济学逻辑的因子假设、生成无未来函数的向量化因子代码，并根据考官诊断自动反思与渐进进化。
   - 实盘阶段：最终沉淀并进入执行的仍是 **100% 固定、确定、可复现的数学策略与风控状态机**（零实盘 LLM 调用、零幻觉、零 API 延迟、零高频 Token 浪费）。
2. **研究看全市场，执行做 10 万资金中小合约离散优化**
   - **研究池（61 个品种）**：按上市时间和实际数据筛选。Phase 2 保留原 48 个品种，Phase 3 加入 13 个品种。详见[扩展清单](docs/UNIVERSE_EXPANSION.md)和[滚动数据使用说明](docs/ROLLING_DATA.md)。
   - **10 万执行子池（~24 个中小合约）**：自动过滤单手名义价值超过 6.5 万元的大合约（如原油 SC 单手 50–60 万，严禁 10 万资金重仓赌博），通过 **波动率倒数定仓 + 板块风险上限**，让 10 万资金也能稳健分散持有 4–8 个跨板块多空仓位，总名义杠杆严控在 `≤ 3.0x`。
3. **数据双轨制 + `as_of_date` 硬时间锁与按季度滚动进化（Quarterly Walk-Forward）**
   - **信号轨**（向后价差平移复权）与 **收益轨**（真实主力合约收益 + 换月滑点）严格分离，杜绝主力换月跳空造假。
   - Phase 2 保留 `Train (2015–2021)` / `Validation (2022–2023)` 作为冻结的静态人工基准档案；**从 Phase 3 起，全历史时间轴作为 AI 思考与实践的滚动舞台**：每个季度末设定虚拟决策日 `as_of_date`，底层代码强制封锁任何 `> as_of_date` 的未来行情与未来宏观资讯，产出的固定策略封箱盲跑下一完整季度，将各季样本外净值首尾拼接检验整套工作流的真实生命力。

---

## 二、五层工业级系统架构

```mermaid
flowchart TD
    L1["Layer 1: 期货专用数据与宏观底座 (TqSdk + AkShare)\n全合约链 / 双轨复权 / 期限结构 / 仓单基差 / 金融宏观锚 / 季度宏观情境库"]
    L2["Layer 2: Alpha-GPT 季度滚动因子挖掘工厂 (离线研究)\n宏观情境辅助 -> Hypothesis/Critic 季度反思 -> 向量化双维考官 -> 名人堂 Vault"]
    L3["Layer 3: 多因子合成与 10w 组合风控引擎\n对称正交化 / 波动率目标定仓 / 板块风险预算上限 / 离散手数优化"]
    L4["Layer 4: 事件驱动高仿真回测\n真实滑点 / 平今高费率惩罚 / 涨跌停顺延 / 换月损耗 / 盯市保证金"]
    L5["Layer 5: TqSdk / CTP 实盘与运维\nSimNow 仿真 -> 实盘自动移仓 / 长假降仓 / 实盘-回测每日对账 / 告警"]

    L1 --> L2
    L1 --> L3
    L2 -->|"通过四道硬门禁的固定数学因子"| L3
    L3 --> L4
    L4 -->|"季度滚动样本外 & SimNow 验收通过"| L5
```

---

## 三、项目目录结构

```text
F:\AlphaForge\
├── README.md                  # 项目总览与快速指南
├── ROADMAP.md                 # 四阶段工业级路线图、里程碑与验收门禁
├── docs/
│   ├── ARCHITECTURE.md        # 五层架构详细工程设计说明书
│   └── CTA_GLOSSARY.md        # 国内商品期货 CTA 流派、术语与避坑手册
├── config/
│   ├── settings.yaml          # 全局参数（样本切分、考官门禁、10w 风控红线）
│   └── universe.yaml          # 61 个研究品种、48 个历史基准品种和执行提示
├── src/alphaforge/
│   ├── config.py              # 配置加载与路径管理
│   ├── data/                  # Layer 1: 数据同步、双轨复权、另类与宏观数据底座
│   ├── factors/               # 人工基准因子库 + AI 名人堂因子注册表
│   ├── evaluator/             # 期货双维度考官（TS + XS + 普适性 + 高原 + 正交）
│   ├── factory/               # Layer 2: Alpha-GPT 季度滚动因子挖掘闭环
│   ├── portfolio/             # Layer 3: 多因子合成、ATR 波动率定仓与 10w 离散优化
│   ├── backtest/              # Layer 4: 事件驱动高仿真期货回测引擎
│   └── execution/             # Layer 5: TqSdk/CTP 执行、移仓、长假风控与对账
├── data/                      # 本地数据湖（Parquet/SQLite/季度宏观情境库，已 .gitignore）
├── reports/                   # 因子体检 HTML 与组合回测报告
├── logs/                      # 运行日志与交易审计记录
├── scripts/                   # 数据同步、因子挖掘、回测与仿真启动脚本
├── tests/                     # 单元测试与防泄露回归测试
├── pyproject.toml             # 依赖与打包定义
└── .env.example               # 环境变量模板（TqSdk / CTP / LLM / 告警）
```

---

## 四、关键风控铁律（写入配置文件硬约束）

| 风控维度 | 硬约束阈值 | 工程目的 |
| :--- | :--- | :--- |
| 单手名义价值上限（10w 阶段） | `≤ 65,000 CNY` | 自动隔离原油/沪铜/黄金/股指，防止单手高杠杆爆仓 |
| 总名义杠杆上限 | `≤ 3.0x`（总名义 `≤ 30万`） | 极端流动性危机相关性趋近 1 时保命 |
| 保证金占用上限 | `≤ 35%` | 预留 65% 可用资金扛连续极端波动与盯市划转 |
| 单一板块风险预算上限 | `≤ 35%` | 杜绝同时重仓螺纹/热卷/玻璃/纯碱的“假分散” |
| 交割月前移仓底线 | 提前 `≥ 30` 自然日 | 严禁个人户违规持仓进入交割月 |
| 长假风控 | 节前 2 个交易日自动降至 `30%`（或空仓） | 规避春节/国庆期间外盘暴走导致的节后一字板 |
| 主决策周期 | 日频（平均持仓 5–20 天） | 规避国内期货极高的日内“平今手续费”惩罚 |

---

## 五、快速开始

```powershell
Set-Location -LiteralPath 'F:\AlphaForge'

# 1. 创建虚拟环境并安装基础依赖（或复用本地 Python 3.12 环境）
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[data,ai,dev]"

# 2. 复制环境变量模板并填入 TqSdk / SimNow / LLM 配置
Copy-Item .env.example .env

# 3. 运行冒烟测试验证环境与风控配置
pytest -v
```

> 详细开发计划请阅读 [ROADMAP.md](ROADMAP.md)，五层系统设计请阅读 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)，期货量化流派与避坑指南请阅读 [docs/CTA_GLOSSARY.md](docs/CTA_GLOSSARY.md)。

### Phase 2 离线基准

```powershell
# 合成样例，生成 reports/phase2_demo.html 和同名 JSON
.\.venv\Scripts\python.exe scripts\run_phase2.py --demo

# 本地历史数据，生成 reports/phase2_baseline.html 和同名 JSON
.\.venv\Scripts\python.exe scripts\run_phase2.py
```

正式运行需要 Phase 1 双轨、期限结构、仓单和交易成本表。输入字段、样本边界及验收口径详见 [Phase 2 设计说明](docs/PHASE2_DESIGN.md)。样例不可用于业绩验收。

本地研究库的来源、补采范围、离线复现步骤与限制见 [Phase 1 数据交接](docs/PHASE1_DATA_HANDOFF.md)。当前全池研究场景已覆盖全部需计费品种日，其中 4,293 行使用 2015 年保守高位压力估算（经 `--without-dce-2015` 对照验证后已签字放行）。**Phase 2 已完成工程验收与人工 6 因子基准冻结**，已就绪进入 **Phase 3（AI 因子挖掘工厂）**。运行 `scripts/audit_research_lake.py` 会在 `reports/research_fee_requests.csv` 按交易日列出待原件替换的开平合约；使用 `--without-dce-2015` 或 `--inventory-sensitivity` 可分别复现成本和库存敏感性对照。
