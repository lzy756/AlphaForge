# Phase 3 滚动数据说明

截至 2026-12-27，行情、主力、收益与期限结构覆盖 2015-01-05 至 2026-12-25 的 2,912 个交易日，研究池为 61 个品种，市场可用日以 `data/processed/rolling/real_returns.parquet` 为准。Phase 2 的 48 品种冻结快照仍截止于 2023-12-29，原有数据与六因子历史基线保持原样。Phase 3 独立使用 `data/processed/rolling/`，按季度向前推进。

## 读取与时间锁

```python
from alphaforge.data.macro_context import load_phase3_context

baseline = load_phase3_context()
research = load_phase3_context(as_of_date="2026-12-25 18:00:00")
research.spot_basis_rate
research.project_basis_rate
```

不指定路径时，显式日期优先使用已建好的滚动库。2024 年起若滚动库缺失会报错。仅传日期代表当日结束。日内研究请使用带时分秒的字符串或带时区的时间戳，以明确区分零点和全天。时间统一按上海时间解释。返回的 `Phase3Context` 含 `market`、`spot_basis_rate`、`project_basis_rate`、`macro_anchors`、`endogenous_market`、`endogenous_sector` 和 `quarterly_macro`。基差与仓单数据按每行 `available_at` 过滤，统一锁定到交易日 18 时。

| 可见时间 | 可用内容 |
| --- | --- |
| 15:15 | 当日日线和收益，此前只读前一个交易日及更早数据 |
| 15:30 | 当日期限结构 |
| 18:00 | 仓单、现货基差、项目主力基差、日频宏观和已到可用日的季度档案 |

这些是项目的可用时间约定。数据还须满足各表的发布时间限制，美元指数使用国内交易日之前的最近收盘。旧档案保留原文和原可用日，尚未逐条复核发布时刻及历史修订版本。

## 实际覆盖

| 数据 | 覆盖和限制 |
| --- | --- |
| 行情、主力、收益、期限结构 | 末日均有 61 个品种。2024 年以来 42,962 条有效收益，另有 4 条上市预热记录 |
| 品种池 | [新增 13 个品种](UNIVERSE_EXPANSION.md)。研究池未覆盖全部挂牌合约。铅和锡从 2016 年起，豆一和豆二从 2019 年 11 月起且早期有缺口。上市日期只控制准入，实际回放还要检查数据是否有效 |
| 日频宏观 | 国债收益率、美元兑人民币、滞后美元指数、沪深 300、中证 500 延至 2026-12-25 |
| 手续费及保证金 | 使用 12 月 23 日的 [future-meta 快照](https://github.com/zynthium/future-meta/releases/download/data-20261223T105038Z-fb95d46016ac/latest.fmeta.zst)。12 月 24、25 日共 122 行沿用最近参数，标记为估算 |
| 现货基差与项目主力基差 | 100ppi 日度页面扩展前覆盖 52 个品种，时间范围 2015-01-05 至 2026-12-25。扩展前发布后 `spot_basis` 120028 行、`project_basis` 117895 行，原始 42 品种 2015-2023 历史 75964 行逐行保留不变。2024 年起 723 个交易日页面中 2025-01-27 为显式无数据，2018-09-12 旧源同样无数据，两日不填充。`project_basis` 用同一现货价拼接本地 `real_returns` 的主力合约与未复权收盘价，并额外接入 `cs` 的补充基准价，`cs` 仅进入 `project_basis`。该补充序列仅确认 909 条观测（2022-08-17 至 2026-12-25，2024 年起 723 个交易日中 579 条），不填充。`spot8` 与经专项审批的同花顺期货通官方现货地图（`ths_spotmap`）补充基准价按下方审批范围只并入 `project_basis`，扩展后的行数、品种、首末日期与缺口以 `data/raw/rolling/spot8/verified/accepted_rows.csv`、`data/raw/rolling/spot8/ths_spotmap/approved_audit.json`、`data/processed/rolling/coverage.json`、`reports/rolling_alt_coverage.json` 和 `reports/rolling_alt_coverage_gaps.csv` 为准，不在本文写死。基差率统一按期货价 / 现货价 - 1 计算，`dom_basis` 为期货价减现货价。100ppi 页面展示的现期差为现货价减期货价，解析时用于校验单位换算并按项目口径翻转符号。所有基差记录 `available_at` 为交易日 18 时，不做前向填充 |
| 仓单、席位 | 仓单按实际来源区分。大商所使用官方 `dce_official_wbill`，覆盖数量随官方缓存刷新动态变化，以 `data/raw/rolling/dce_official/audit_report.json` 及发布后的覆盖报告为准。广期所使用官方 `gfex_official_wbill`，`scripts/cache_gfex_chrome.py` 通过本地 Chrome 采集官方数据，`scripts/supplement_rolling_receipts.py --parse-only` 只解析缓存，缓存齐全时不产生网络请求。上期所、能源中心、郑商所补录来自各自官方历史缓存，来源与单位见 `data/raw/rolling/receipts_extra/sources_and_units.csv`；上期所白银（`ag`）仓单原始单位为千克（kg），不是吨，未做换算。官网明确零值保留为 0，仅有预报或无披露的日期记为缺失，分类见 `data/raw/rolling/receipts_extra/absent_disclosures.csv`，不填零、不前向填充。席位仍仅郑商所 19 个品种 |

季度库 `data/macro_context/quarterly_macro.json` 覆盖 2015-Q1 至 2026-Q3，共 47 季。2024 年起每季附原始公告链接，采用当季已发布的地产投资、原煤产量及美联储决定。国内利率取本地宏观表，有公告依据时附 LPR。市场广度按季内至少有 40 条有效毛收益的品种计算，逐日复利。未结束的季度单独记录于 `current_quarter.json`，不参与历史检索。季末需重新核验来源、重算全季指标后再归档。

## 补充基准价（spot8）

`spot8` 先用 `scripts/spot8_continuity.py` 审计缺口并整合历史已批准记录与新增报价，再由 `scripts/build_spot8_basis.py` 离线校验生成候选，最后用 `scripts/publish_rolling_alt.py --basis` 原子并入 `project_basis`。来源准入与流程说明见 [现货连续性与增量发布技能](../.agents/skills/alphaforge-spot-continuity/SKILL.md)。其余品种与观察结果只留在各目录的 `references.csv` 或原始缓存，不进入基差表。

- `AP`：山东栖霞 80# 一二级，区间报价先取中点，多报价取中位，单位 CNY/t。
- `ao`：山西氧化铝现货。
- `b`：日照进口大豆分销价。
- `CJ`：河北一级灰枣，早报内容可能反映前日，按实际发布日归属。
- `PK`：银河全国交割标准一级油料米，按实际发布日归属。
- `nr`：青岛市场 STR20（泰国20号胶）现货人民币参考价。

缺失日期不填充，不把期货价或昨日行情改写成当日现货。`lu` 的舟山保税低硫燃料油船供报价包含双边及期货基准，单独保存在 `data/raw/rolling/spot8/bonded/lu_spreads.csv`，公式依据见 [国家能源局转载页](https://obor.nea.gov.cn/detail2/17755.html)。`sc` 的 Dubai 与到岸指数不是国内保税现货，保留在 `data/raw/rolling/spot8/bonded/references.csv`。

日常增量流程先审计缺口，再合并已批准历史与新增报价。下列命令中的品种清单仅为示例，按实际获批范围替换：

```powershell
python scripts/spot8_continuity.py audit --start 2024-01-01
python scripts/spot8_continuity.py combine --add agri:AP,pulse:CJ,pulse:b,peanut:PK,rubber:nr
python scripts/build_spot8_basis.py --approve combined:AP,combined:CJ,combined:PK,combined:b,combined:ao,combined:nr
python scripts/publish_rolling_alt.py --basis --dry-run
python scripts/publish_rolling_alt.py --basis
python scripts/audit_rolling_lake.py
```

旧命令只用于尚无已批准历史时的初始基线，已有审批记录后不要再用它覆盖合并结果：

```powershell
python scripts/build_spot8_basis.py --approve agri:AP,metals:ao,metals:b,screened:CJ,screened:PK,screened:nr
```

`build_spot8_basis.py` 输出 `data/raw/rolling/spot8/verified/project_basis.parquet`、`accepted_rows.csv`、`rejected_rows.csv` 与 `audit.json`，逐行保留审批范围、声明基准和拒绝原因。`accepted_rows.csv`、`ths_spotmap/approved_audit.json` 与发布后的覆盖报告是扩展后行数和日期的唯一动态口径。发布前先运行 `--basis --dry-run` 检查计划写入，发布后再运行 `scripts/audit_rolling_lake.py` 验收。

### 官方现货地图专项准入（ths_spotmap）

对于仅提供日度日期与价格、不含逐行 `HH:MM:SS` 发布时刻的公开官方序列（同花顺期货通 `spot_map`），`scripts/spot8_ths_spotmap.py` 默认只输出 `references.csv`、`candidate_series.csv` 与 `overlap_audit.json`，不写 `quotes.csv` 也不伪造发布时刻。完成重叠期价格与涨跌方向审计并获明确审批后，才以显式 `--build-approved-basis` 离线构建 `data/raw/rolling/spot8/ths_spotmap/approved_project_basis.parquet` 与 `approved_audit.json`，统一锁定 `available_at` 为交易日 18 时，来源标记为 `ths_spotmap_<symbol>_<location>`：

- `b`（日照港进口大豆分销价）：与既有 `spot8` 日照港逐页记录做增量合并（在合并容差内保留既有记录，31/31 重合日实测 0.00 差值）。
- `PK`（山东临沂花生米含油≥45%）、`ao`（山西氧化铝）、`nr`（泰国 20# 标胶）：在 `project_basis` 中通过 `--supersede-spot8-symbols PK,ao,nr` 以单一连续基准受控替代零散 `spot8_*` 行，避免多源切换导致基差变化跳变；发布器校验每个被替代的既有/新增 `spot8_` 交易日均由 `ths_spotmap` 覆盖（绝不静默删失已有交易日），且 `spot8/verified/accepted_rows.csv` 原样保留作为独立逐页交叉校验锚点。
- `lu`（舟山低硫燃料油）保留在候选与重叠审计文件中，不纳入 `project_basis`。
- `scripts/publish_rolling_alt.py --basis` 校验 `ths_spotmap_` 来源前缀与 `approved_audit.json` 的行数及 SHA-256 绑定，拒绝替代任何非 `spot8_` 主源（`spot_basis`、`100ppi`、`extra_spot`），重复运行保持幂等；无新增 100ppi 行时 `spot_basis.parquet` 的行数与数值不变且绝不混入 `ths_spotmap_` 记录。
- 风险说明：`ths_spotmap` 原始接口仅含交易日与价格，无法独立证明历史每条报价均在当日 18 时前首次发布或未事后修订；对盘前/收盘时刻极度敏感的研究可按 `source` 排除 `ths_spotmap_*` 或将其滞后 1 个交易日做敏感性复核。

```powershell
python scripts/spot8_ths_spotmap.py --build-approved-basis --approve-symbols b,PK,ao,nr --supersede-spot8-symbols PK,ao,nr
python scripts/publish_rolling_alt.py --basis --dry-run
python scripts/publish_rolling_alt.py --basis
python scripts/audit_rolling_lake.py
```

## 本地刷新与验收

使用项目虚拟环境，需具备天勤账号配置、原有 Phase 2 原始及处理数据、交易所历史缓存和 `data/raw/rolling/latest.fmeta.zst`。下列日期为本次运行的最后交易日。行情和缓存文件仅在本地保存。

```powershell
python scripts/sync_rolling_daily.py --end 2026-12-25
python scripts/cache_rolling_alt.py
python scripts/build_rolling_alt.py
python scripts/build_rolling_lake.py --exchange-backfill --macro --allow-provisional

# 基差 A/B 与补充基准价
python scripts/cache_basis_chrome.py
python scripts/build_rolling_basis.py
python scripts/extra_spot_chrome.py --symbols cs --min-date 2015-01-05 --max-pages 65 --verify-details 6

# 仓单按实际来源刷新
python scripts/cache_gfex_chrome.py
python scripts/supplement_rolling_receipts.py --parse-only
python scripts/dce_receipts_chrome.py

# 校验并发布候选到滚动库
python scripts/publish_rolling_alt.py --dry-run
python scripts/publish_rolling_alt.py
python scripts/audit_rolling_lake.py
```

缓存脚本有来源未取全时返回非零值。先核对各来源统计，再决定是否构建有缺项的表。默认构建要求费率档案覆盖全部日期，显式允许估算时最多延后两个交易日。取得新费率文件后，若行情未变，可执行 `python scripts/build_rolling_lake.py --reuse-tracks` 重新计费，再运行验收。

100ppi 基差页面与补充基准价只通过 Chrome CDP 采集，`scripts/cache_basis_chrome.py` 使用独立临时配置并串行限速，未提供其他传输回退，遇到明确封禁即停止。`scripts/build_rolling_basis.py` 读取 A 采集的缓存并保持原始 42 品种历史不变，输出 `data/raw/rolling/basis_built/spot_basis.parquet` 与 `project_basis.parquet`。`scripts/extra_spot_chrome.py --symbols cs --min-date 2015-01-05 --max-pages 65 --verify-details 6` 输出 `data/raw/rolling/extra_spot/project_basis.parquet`，仅确认 909 条观测且不填充，发布时只并入 `project_basis`。`scripts/publish_rolling_alt.py` 校验重合值后原子合并到 `data/processed/rolling/alt/`，不整表替换。`scripts/dce_receipts_chrome.py` 可续跑，大商所覆盖范围与缺口以 `data/raw/rolling/dce_official/audit_report.json` 及发布后的覆盖报告为准。`scripts/audit_rolling_lake.py` 在发布后同样运行，用于验收合并后的滚动库。

`reports/rolling_audit.json` 记录各表和品种首末日期、记录数、末日缺项、预热及估算情况。`data/processed/rolling/coverage.json` 保存费率档案时间和 SHA-256。基差、补充基准价与仓单候选的审计和证据位于 `data/raw/rolling/basis_built/basis_audit.json`、`data/raw/rolling/basis_built/page_evidence.jsonl`、`data/raw/rolling/extra_spot/audit.json`、`data/raw/rolling/extra_spot/observations_evidence.jsonl`、`data/raw/rolling/dce_official/audit_report.json`、`data/raw/rolling/receipts_extra/audit_summary.json`、`data/raw/rolling/receipts_extra/absent_disclosures.csv` 和 `data/raw/rolling/receipts_extra/gfex_fetch_manifest.csv`。发布后的覆盖报告位于 `reports/rolling_alt_coverage.json` 与 `reports/rolling_alt_coverage_gaps.csv`。
