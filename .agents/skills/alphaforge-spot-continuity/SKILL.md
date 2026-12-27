---
name: alphaforge-spot-continuity
description: 在 AlphaForge 审计或补采中国商品期货现货报价、项目主力基差、spot8 或 project_basis 的交易日缺口。用于苹果、红枣、花生、氧化铝、豆二、20号胶、低硫燃料油和原油的历史连续性、报价口径、时间锁及增量发布。纯仓单、宏观或策略工作不触发。
---

# 期货现货补采与连续性核验

在仓库根目录运行。先读 [滚动库说明](../../../docs/ROLLING_DATA.md)，确认用户要求的日期范围、品种和操作边界。仅查状态时读已有报告或在内存里统计，不启动采集或发布。用户只要求找来源时，不修改数据。需要团队协作时按品种和输出目录隔离任务，由一人负责验收与发布。

## 定位缺口

从 `data/processed/rolling/real_returns.parquet` 取各品种主力合约非空且未复权收盘价为正的交易日。以 `alt/project_basis.parquet` 的品种、日期键计算覆盖。截止日默认取实际行情末日，避免把周末、节假日、上市前或无行情日期列为报价缺口。时间窗由任务决定，以下为 2024 年起的示例。生成报告会写入指定目录。

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py -B scripts/spot8_continuity.py audit --start 2024-01-01 --out-dir reports/spot8_continuity
```

先看 `summary.csv` 的 expected、observed、longest_missing_run、trailing_missing，再用 `gaps.csv` 确定起止日。优先补最长断档或近期断更。分开报告历史有记录的品种数、窗口内品种日覆盖率及末日实际品种数。旧窗口与新窗口应使用相同日历。

## 按来源取证

开始采集前读取 [品种和来源](references/sources.md)。优先复用本地证据和公开归档。新增来源用独立目录 `data/raw/rolling/spot8/<来源>/`，公开种子放 `config/spot8_seeds/`。缓存与正式数据通常被 Git 忽略，换工作区后先检查文件能否读取。缺缓存时不要把空输出当成零行情。

- 每条报价保留原文、链接、真实发布日期与时刻、规格、产地、税费声明、单位和换算方法。区间保留上下界，计算中点或中位数时明确标注。税费未注明就记录未知。
- 以北京时间核验发布和最后更新时间。正文明确写昨日、上周、其他报价日，或不能验证在当日 18:00 前可见的记录，存入 `references.csv`。按发布日使用的研报只代表当时可见的信息，标明采价时刻未知。图片须同时核对现货列、规格说明和算术关系。
- `quotes.csv` 表头为 `symbol,trade_date,spot_price,unit,published_at,source,url,grade,location,tax,evidence`。日期和时间用 `YYYY-MM-DD`、`YYYY-MM-DD HH:MM:SS`。证据路径相对项目根目录且位于该原始库下。不得用期货加减基差反推现货，禁止前向填充、插值、缺失填零或将隔日发布的价格回写。

## 合并与验收

只有任务包括入库时才执行 [增量发布流程](references/publish.md)。先保留旧审批记录和基差表，核对重复键与价格分歧，预演后再发布。主力基差按当日本地主力未复权收盘价减现货价，基差率为期货价除以现货价减一。可见时刻为该交易日 18:00。

交付时列出各品种新增有效天数、最长断档变化、最新日期、仅供参考的来源与仍存在的限制。报告本次验证结果及证据路径，避免用抓取页数替代有效天数。
