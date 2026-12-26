# Phase 1 研究库交接与 Phase 2 验收

本次快照覆盖 2015-01-05 至 2023-12-29，共 2,189 个交易日。训练截至 2021 年，验证使用 2022–2023 年。**全池成本压力场景已跑通，整数仓夏普未达标。** 数据质量报告的六项结构与一致性检查不等于历史数据完整，也不包含策略表现验收。

## 已验证的本地数据

| 数据 | 本次结果 | 核验重点 |
| --- | ---: | --- |
| 合约日线 | 677,700 行，48 个品种 | 4,004 个合约，2,025 个有末交易日。其余按交割月首日限制退出。仅 32 个品种覆盖至少 8 年。 |
| 主力映射、信号、实际收益 | 每表 83,000 行 | 81,472 行有效收益，105 行预热，1,423 行无有效标记，其中 9 行换月缺腿。 |
| 期限结构 | 81,120 行 | 覆盖 48 个品种，不保证每个交易日均有可用次月。 |
| 主力小时线 | 561,801 行，46 个品种 | 77,969 个品种日有成交记录，与日线收盘一致 77,878 个。仅作研究对照，日频回测不读取小时线。 |
| 仓单 | 50,357 行 | 32 个品种。新增上期所黄金 2,189 行、郑商所 2015 年 1,522 行。未纳入大商所 99qh 库存。 |
| 前 20 名持仓 | 24,432 行 | 郑商所 14 个品种，2,189 个交易日。只计有 20 名且与交易所合计相符的品种排名。另有 280 行不足 20 名，仅留在原始目录。 |
| 现货与基差 | 75,964 行 | 42 个品种，2,188 个交易日。近月有效 75,939 行，主力有效 75,941 行。 |
| 成本 | 81,577 / 81,577 个需定价的品种日 | 49,707 行直采，27,577 行来自第三方汇编，4,293 行含估算。适用于日频开仓和平昨，未模拟平今优惠。 |
| 接入检查 | 44 个品种，2,014 个交易日 | 从 2015-09-21 起检查接口。按可用性筛选，存在选择偏差。 |

### 缺口和阻断条件

- 主力 60 分钟线见 reports/intraday_coverage.csv。主力映射有 81,579 个可核对的品种日，其中两日有新合约行情但缺旧腿，故较收益可计费行数多两行。仅使用 2023 年 12 月或更早到期的合约，跨入 2024 年的文件整份排除，影响 3,609 个品种日，含 br、lc 全部目标日期。2023-01-18 的 si2308 原档 45 条全部零量，留空。以整点为边界聚合有成交的 5 分钟线，跨休市的小时可只有部分成交时段，最早在整点结束时使用。晚间和凌晨行情按交易日历归入下一交易日。
- 47,551 个品种日开高低收全部一致，30,418 个品种日至少一项有差异，其中 91 个收盘不一致。高、低价差异分别涉及 17,729 和 19,244 个品种日，可重叠。差异未全部解释，小时线未经独立验收，不能直接替代日线。部分大商所早期日线由同一份 5 分钟档案补充，同源匹配不构成独立复核。
- 席位只覆盖郑商所，未将各合约前 20 名相加冒充品种排名。现货来源未提供 AP、PK、ao、cs、lu、sc 的可用记录，2018-09-12 源页面明确显示暂无数据。29 个品种日有零报价或合约代码被截断，按腿置空，其中 19 行仅保留现货。按期货价减现货价计算基差，使用供方标注的主力合约，可能与项目主力不同。原网页标注 16 时 30 分，按 18 时入库，未做跨日填充。
- 郑商所 2015-01-05 至 2015-09-18 的 1,365 个品种日已按下表估算手续费。CF、FG、MA、OI、RM、SR、TA 各 175 行，SF 94 行、SM 46 行。旧版结算参数已匹配保证金，开仓及平昨原件仍待补。仓单方面，旧版文件未刊载前段的 SF、SM。
- 大商所 i、jd 的 186 条新浪行情疑似混入上一交割年度同月合约。23 个合约均出现相同模式，异常行落在前一年同月合约的交割月内，两份合约参数首尾衔接。已将 43 条 i 和 143 条 jd 单独存入 data/raw/research_build 对应品种的 ambiguous_dates.parquet。保留原件，未重新指派合约年份。证据见 data/raw/dce_date_review/。此前缺费的 21 个主力品种日涉及这些行情，重算后不再按原合约计价，不能计作新增 21 条交易所费率。新合约链已覆盖原 jd 换月缺口。
- 大商所 12 个老品种的日线均已覆盖 2015-01-05 至 2023-12-29，原 2019-04-22 断层已补。优先天勤，再用新浪，最后用分合约 5 分钟聚合结果补至 2019-04-23，新增 64,338 条。天勤与新浪收盘价差异 1,641 处。177 个主力品种日中，168 个可用 5 分钟收盘价复核，其余 9 个由同日同合约现货对比日报交叉印证。非主力仍有 66 处聚合价支持备选来源，另有 908 处无 5 分钟对照，保留原优先级和 reports/dce_close_review.csv。
- 原始日历来自新浪，节前标记取相邻交易日相差至少 4 个自然日之前的两个交易日，为日历近似，未核验逐次休市公告发布时间。仓单以交易日 18 时作为可用时间假设。
- 默认命令保留缺费和未解决持仓缺价的报错。实际仍有 1,423 个品种日缺有效标记，分布于 fu、SF、SM、ni。在原始行情中保留缺报和无合约状态，不插入虚构成交价。尚未验收日增量耗时。

## 来源与复核

1. SHFE、INE、CZCE 行情按 exchange_history、neon、tq_research 顺序取有效行，DCE、GFEX 按 tq_research、neon 顺序。无成交和价格非法记录不参与计算。来源与冲突保存于 `data/raw/research_build/<品种>/`。部分历史接口返回完整合约响应，研究缓存只保留 2015–2023 年交易日。不得使用 2024 年起的样本外交易记录。
2. 上期所黄金只有一行“上期所交割库”，不重复加总。郑商所历史文件来自 `data/raw/czce_supplement/`，与现有仓单表接续。大商所第三方库存存在单位及来源疑问，留在 `data/raw/neon_dce/`。
3. 交易所直采优先。大商所与广期所缺失参数来自 [future-meta](https://github.com/zynthium/future-meta) 的公开交易所参数汇编，版本摘要 `fb95d46016ac`。完整规则快照含研究期外元数据，查询仅提取研究期记录。原始数据许可与代码许可不同，见 `data/raw/dce_supplement/evidence/future_meta_DATA_LICENSE.md`。不随代码发布数据。
4. 归档与广期所直采 22 天的 115 条参数完全匹配。其他交易所对照仅支持口径核对，大商所缺独立的全量原件。详见 `data/raw/{dce_supplement,gfex_supplement}/README.md`。脚本按日期、品种、合约匹配，换月按新腿开仓和旧腿平仓。加工表的 `fee_source_open`、`fee_source_close` 标明来源。冲突或重复参数报错。无当前费率回填、零成本假设或历史插值。
5. 逐品种证据见 data/raw/czce_fees_review/product_evidence_matrix.csv。旧公告不能独立证明整段实际执行费率。reports/research_fee_requests.csv 保留所有待原件替换的开平合约，reports/estimated_fees.csv 保留估算行、来源和保证金。
6. 郑商所会员排名见 `data/raw/seat_supplement/verification_summary.json`。现货基差来源为生意社的历史现货与期货对比日报，抓取清单与单位核验见 `data/raw/basis_supplement/evidence/`。两项均已处理全部 2,189 个目标日期。

7. [分合约 5 分钟归档](https://github.com/Freddy-Hexas/china-futures-5min-2015-2025)使用缓存清单中的文件大小和 Git 对象摘要核验，按成交量大于零筛选。日线补充要求存在 14:55 时段。小时线按当前主力映射重新选择合约，按小时首笔开盘、最高、最低、末笔收盘、成交量之和与末笔持仓量聚合。对账见 `reports/intraday_exceptions.csv`。

## 2015 年费用与缺报处理

郑商所仅补旧版结算参数中缺失的开仓与平昨费。单边按每手人民币元计算，开仓和平昨同价，换月分别对新旧腿计费。逐笔见 `reports/czce_2015_fee_estimates.csv`。

| 品种 | CF | FG | MA | OI | RM | SF | SM | SR | TA |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 单边元/手 | 10 | 15 | 6 | 6 | 12 | 9 | 10 | 4 | 6 |

依据为研究期可核验的逐品种开仓、平昨高位和存档合约标准。SR 取 4 元，MA 的另一种万分之一口径按该段最高成交价折算不超过 2.716 元。该表只用于事后压力测试，无法证明覆盖每一份历史临时调整公告。估算保留 `estimated_upper_2015` 标记，已有费表优先。回测另乘 1.2 倍手续费系数，每边加 1.5 个最小变动价位滑点。

大商所新增早期日线中，2015 年共 2,928 个品种日缺费率和保证金原件。单独标为 `dce_stress_2015`，按 2016–2023 年归档的高位参数进行压力测试。c、cs、l、m、p、v、y 分别为每手 1.2、1.5、2、1.5、2.5、2、2.5 元。i、jd 按成交额万分之三，j、jm 万分之七点二，pp 万分之二点四。j、jm 保证金率为 30%，其余为 20%。可单独排除这一交易所的 2015 年数据复算。

`gap_execution.parquet` 只影响执行。短缺报时暂停该品种交易，按最后可见价格暂估旧仓，最多保留五个交易日。旧合约再有报价时按开盘计入累计价差、滑点及平仓费。缺报期回撤可能偏低。无法定价的持仓及期末冻结持仓触发报错。事件明细见 `reports/gap_execution.csv`。

## 最小变动价位

按执行交易日生效，包含前一自然日的对应夜盘。对元数据与静态配置的差异，要求该合约所有在库交易日均符合历史规则，且开高低收均能整除当日价位。已逐合约核对 57 个差异，保留原始数值与报告明细。菜油和黄金的早期变化由价格检查另行发现。

| 品种 | 交易日规则 | 来源 |
| --- | --- | --- |
| OI | 2018-05-16 起由 2 调为 1 | [郑商发〔2017〕303 号](https://www.hxqh.com/htmls/notice/20171228/1a57524d7cbf4014b454ea4dab1014cc.html) |
| au | 2019-12-10 起由 0.05 调为 0.02 | [黄金合约调整通知](https://www.ciccwmf.cn/gsgg/73549.jhtml) |
| l、v | 2021-11-01 起由 5 调为 1 | [大商所〔2021〕47 号](https://www.gjqh.com.cn/ws-2003417-c0002_54-cn/news_63399.shtml) |
| bu | 2022-03-16 起由 2 调为 1 | [上期所沥青合约修订](https://www.bocifco.com/newsinfo.aspx?cid=3&id=46520) |
| lc | 2023-07-21 至 2023 年末使用 50 | [广期所发〔2023〕153 号第十条](https://www.cnstock.com/image/202307/11/20230711153418761.pdf#page=2) |

## 本地复现

在仓库根目录使用 PowerShell。需要已有的分来源缓存，Git 不跟踪原始数据和生成报告。先保存需要保留的旧版输出。第一条重算上期所仓单，重建脚本覆盖标准日线、合约元数据、双轨、期限结构、仓单和成本表。只有当全部品种中间表已经按当前规则生成时，才能用 `--finish` 跳过逐品种重算。不要用默认联网同步替代研究库重建。

```powershell
.\.venv\Scripts\python.exe -c "import sys; sys.path.insert(0,'scripts'); import normalize_exchange_history as h; h.stocks()"
.\.venv\Scripts\python.exe scripts/aggregate_intraday_history.py
.\.venv\Scripts\python.exe scripts/build_research_lake.py
.\.venv\Scripts\python.exe scripts/aggregate_intraday_history.py --hourly
.\.venv\Scripts\python.exe scripts/audit_intraday_history.py
.\.venv\Scripts\python.exe scripts/audit_dce_prices.py
.\.venv\Scripts\python.exe scripts/audit_research_lake.py
.\.venv\Scripts\python.exe scripts/sync_data.py --report-only
.\.venv\Scripts\python.exe -m pytest -q -W error --tb=short
ruff check .
.\.venv\Scripts\python.exe scripts/run_phase2.py --data-dir data/processed/adapter_check --output-dir reports/partial_check
```

逐品种查看 `reports/research_audit.csv`，逐日查看 `reports/research_gaps.csv`。补采按 `reports/research_fee_requests.csv` 中所列开平合约执行。检查报告 `reports/partial_check/phase2_baseline.html` 仅验证数据接入。全池默认运行 scripts/run_phase2.py。分别追加 --without-dce-2015 或 --inventory-sensitivity 生成独立对照，不覆盖默认报告。
