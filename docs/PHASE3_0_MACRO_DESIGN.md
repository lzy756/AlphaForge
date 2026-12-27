# Phase 3.0 详细工程设计：金融宏观锚与按季度宏观情境底座

> **对应路线图**：`ROADMAP.md` Phase 3.0（金融宏观锚 + 现货基差与项目主力基差接入 + 按当时可用品种计算的内生宏观面板 + 带 `available_at` 时间锁的按季度宏观情境档案）
> **核心纪律**：严格 `as_of_date` 硬时间锁防泄露、海外市场价格严格滞后 1 交易日（杜绝美盘时差泄露）、全离线可单测（依赖注入 Mock）、零破坏既有 Phase 1/Phase 2 测试。

---

## 1. 交付文件与无重叠职责边界

| 文件 | 职责 | 依赖 |
| :--- | :--- | :--- |
| `src/alphaforge/data/macro_loader.py` | 日频金融宏观锚（`macro_anchors.parquet`）Schema 契约、数据源拉取器（中债 10Y/1Y 国债、外管局美元兑人民币中间价、新浪外汇美元指数 DXY、新浪沪深 300/中证 500）、严格滞后对齐与原子 `upsert_parquet` | `schemas.py`, `config.py`, `akshare`（延迟导入） |
| `src/alphaforge/data/macro_context.py` | 1) 季度宏观情境档案校验、时间锁加载与按回撤窗口检索；2) 按当时可用品种计算的内生宏观上下文计算 `build_endogenous_macro(market)`；3) Phase 3 统一带时间锁的数据上下文加载器 `load_phase3_context(root, as_of_date, ...)`（整合 `Market` + `spot_basis` + `project_basis` + `macro_anchors` + `endogenous_macro` + `quarterly_macro`） | `schemas.py`, `config.py`, `evaluator/market.py`, `macro_loader.py` |
| `data/macro_context/quarterly_macro.json` | 覆盖 `2015-Q1` 至 `2026-Q3`（47 个已结束季度）的结构化客观宏观与产业情境档案（每条带 `available_at` 时间锁） | 纯 JSON 数据文件 |
| `scripts/sync_macro.py` | 日频金融宏观锚同步 CLI（拉取并落盘 `data/processed/alt/macro_anchors.parquet`，打印覆盖率、缺失值与滞后对齐审计） | `macro_loader.py` |
| `tests/test_phase3_macro.py` | 全量离线单元测试与防泄露回归测试（DXY 滞后、前缀截断逐比特不变性、季度时间锁、基差 18:00 截断、内生宏观前缀不变性、Mock 同步、真实 JSON 校验） | 测试全部上述模块 |

---

## 2. 日频金融宏观锚契约（`data/processed/alt/macro_anchors.parquet`）

主键：`["trade_date"]`（按 `trade_date` 升序唯一，对齐国内期货交易日历）。

### 2.1 Schema (`MACRO_ANCHORS_SCHEMA`)
| 列名 | dtype | 说明与防泄露口径 |
| :--- | :--- | :--- |
| `trade_date` | `datetime64[ns]` | 国内期货交易日（Asia/Shanghai 归零日期） |
| `cn_10y_yield` | `float64` | 中国 10 年期国债收益率（%，中债国债收益率曲线） |
| `cn_1y_yield` | `float64` | 中国 1 年期国债收益率（%，中债国债收益率曲线） |
| `cn_10y_1y_spread` | `float64` | 期限利差 `cn_10y_yield - cn_1y_yield`（%） |
| `usdcny` | `float64` | 美元兑人民币在岸中间价（元/美元，外管局原始值 ÷ 100） |
| `usdcny_ret` | `float64` | `usdcny` 相对上一交易日的日收益率（首日为 `NaN`） |
| `dxy_lag1` | `float64` | **严格滞后对齐的美元指数收盘价**：取严格满足 `dxy_date < trade_date` 的最近一个 DXY 交易日收盘价（美盘收盘在北京时间次日凌晨，杜绝时差泄露！） |
| `dxy_lag1_ret` | `float64` | `dxy_lag1` 日收益率（首日为 `NaN`） |
| `dxy_source_date` | `datetime64[ns]` | `dxy_lag1` 对应的原始 DXY 交易日（硬性断言：`dxy_source_date < trade_date`） |
| `hs300_close` | `float64` | 沪深 300 收盘价（A 股 15:00 收盘） |
| `hs300_ret` | `float64` | 沪深 300 日收益率（首日为 `NaN`） |
| `zz500_close` | `float64` | 中证 500 收盘价（A 股 15:00 收盘） |
| `zz500_ret` | `float64` | 中证 500 日收益率（首日为 `NaN`） |
| `available_at` | `datetime64[ns]` | 严格设为 `trade_date + 18:00:00`（所有国内日频指标均已公布、DXY 取前一日美盘已收盘值） |
| `source` | `string` | 来源标识，如 `"chinabond+safe+sina"` |

### 2.2 数据源与容错对齐规则
1. **中债 10Y/1Y 国债收益率**：`ak.bond_china_yield(start_date, end_date)`（按 365 天分块，筛选 `曲线名称 == "中债国债收益率曲线"`，取 `日期`、`1年`、`10年`）。若个别国内交易日中债休市/延迟缺失，仅允许**向前填充最多 3 个交易日**（`ffill(limit=3)`，绝不向后填充！）。
2. **外管局美元兑人民币中间价**：`ak.fx_central_parity_safe()`，取 `日期` 与 `美元`（除以 `100.0`），同样最多 `ffill(limit=3)`。
3. **美元指数 DXY**：新浪外汇接口 `https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/var%20_DINIW=/NewForexService.getDayKLine?symbol=DINIW`，解析每段 `YYYY-MM-DD,open,low,high,close`。对齐时使用 `pd.merge_asof(..., allow_exact_matches=False, direction="backward")` 确保 **100% 满足 `dxy_source_date < trade_date`**！
4. **沪深 300 / 中证 500**：`ak.index_zh_daily_sina(symbol="sh000300")` 与 `ak.index_zh_daily_sina(symbol="sh000905")`，取 `date` 与 `close`，按 `trade_date` 精确左连接（若个别日缺失最多 `ffill(limit=3)`）。
5. **可注入数据源（供离线测试）**：`MacroAnchorLoader(processed_dir=PROCESSED_DATA_DIR, ak_module=None, dxy_fetcher=None, max_retries=3, retry_delay=1.0)`。

---

## 3. 内生宏观面板与 Phase 3 点对点数据上下文（`macro_context.py`）

### 3.1 按当时可用品种计算的内生宏观面板（`build_endogenous_macro(market)`）
纯因果计算，仅消费 `market` 中截至当日的历史面板，严格满足前缀截断逐比特不变性：

- **市场级时序面板**（`pd.DataFrame`，index=`trade_date`）：
  - `copper_gold_ratio`：`(notional["cu"] / multiplier["cu"]) / (notional["au"] / multiplier["au"])`（原价铜金比，避免后复权平移失真；若 `cu` 或 `au` 缺失为 `NaN`）
  - `copper_gold_trend_20` / `copper_gold_trend_60`：`copper_gold_ratio` 的 20/60 日对数收益或变动率
  - `crude_oil_trend_20` / `crude_oil_trend_60`：`sc` 复权收盘价的 20/60 日动量（价差 / 滚动波动缩放，或 `sc` 复权价相对 20/60 日均线偏离度）
  - `market_breadth_60d`：当日 `close` 有效且 60 日均线有效的品种中，`close > ma60` 的比例 ∈ `[0, 1]`
  - `market_avg_carry`：全市场当日有效 `market.carry` 的等权均值
  - `market_vol_20d`：全市场等权 `market.gross` 收益的 20 日年化滚动标准差（`std * sqrt(252)`）
  - `market_avg_corr_60d`：全市场有效品种日收益 60 日滚动相关性矩阵的非对角线均值（识别系统性危机相关性飙升；至少 20 个有效日且至少 3 个品种有方差时计算，否则 `NaN`）
- **品种对齐的板块级面板**（`dict[str, pd.DataFrame]`，每个与 `market.close` 同 `index × columns`）：
  - `sector_trend_20d`：每个品种映射到其所属 `market.sectors[sym]` 当日板块内所有有效品种 20 日标准化动量的等权均值
  - `sector_trend_60d`：同上，60 日窗口
  - `sector_avg_carry`：每个品种映射到其所属板块当日有效 `market.carry` 的等权均值

### 3.2 季度宏观情境档案契约与检索
档案路径：`data/macro_context/quarterly_macro.json`（JSON 对象，含 `schema_version`, `updated_at`, `quarters` 列表）。

每条季度记录字段：
```json
{
  "quarter": "2018-Q4",
  "start_date": "2018-10-01",
  "end_date": "2018-12-31",
  "available_at": "2018-12-31",
  "monetary_credit": "...",
  "real_estate_infra": "...",
  "global_usd_rates": "...",
  "commodity_supply_shocks": "...",
  "market_regime": "..."
}
```
核心函数：
- `validate_quarterly_macro(payload)`：校验 JSON 结构、季度格式 `YYYY-Q[1-4]`、`start_date < end_date`、`available_at >= end_date`、季度唯一且升序、五项文本非空。
- `load_quarterly_macro(as_of_date, path=DEFAULT_QUARTERLY_MACRO_PATH)`：硬过滤 `pd.Timestamp(rec["available_at"]) <= pd.Timestamp(as_of_date)`，绝不返回未来季度！
- `retrieve_macro_for_windows(windows, as_of_date, path=DEFAULT_QUARTERLY_MACRO_PATH, include_latest=True)`：输入若干诊断/回撤区间 `[(start_str, end_str), ...]`，先按 `available_at <= as_of_date` 过滤，再返回与任意窗口有日期重叠的季度记录（`include_latest=True` 时额外包含 `<= as_of_date` 的最新已完结季度），按季度去重升序返回，供 Phase 3 Critic Agent 按需低上下文检索。

### 3.3 统一 Phase 3 数据上下文（`Phase3Context` & `load_phase3_context`）
```python
@dataclass(frozen=True)
class Phase3Context:
    as_of_date: pd.Timestamp
    market: Market
    spot_basis_rate: pd.DataFrame       # date x symbol (dom_basis_rate, available_at <= T 18:00)
    project_basis_rate: pd.DataFrame    # date x symbol (project dominant basis, same lock)
    macro_anchors: pd.DataFrame         # date-indexed financial macro anchors (trade_date <= as_of_date)
    endogenous_market: pd.DataFrame     # date-indexed endogenous macro series
    endogenous_sector: dict[str, pd.DataFrame]  # date x symbol sector panels
    quarterly_macro: list[dict[str, Any]]       # available_at <= as_of_date
```
`load_phase3_context(root=None, as_of_date=None, macro_context_path=DEFAULT_QUARTERLY_MACRO_PATH, exclude_dce_2015=False)`：
1. 显式指定 `as_of_date` 时按该时点读取滚动库，省略时沿用 Phase 2 基线。日期表示当天结束，带时间的字符串按上海时间截断。日线、期限结构和晚间数据分别从 15:15、15:30 和 18:00 开始可见。详见[滚动数据说明](ROLLING_DATA.md)。
2. 读取 `signal_bars`, `real_returns`, `alt/term_structure`, `alt/warehouse_receipts`, `trading_costs`（及可选 `gap_execution`）时，在 Parquet `filters` 层即硬截断 `trade_date <= cutoff` 再送入 `prepare(...)`，收盘前排除当日日线，其他数据还要通过发布时间检查。
3. 读取 `alt/spot_basis.parquet` 与 `alt/project_basis.parquet`（若存在），过滤 `trade_date <= cutoff` 且 `available_at` 不晚于该交易日 18 时，日内时点还要求 `available_at <= cutoff`，按 `market.close` 对齐生成 `spot_basis_rate` 与 `project_basis_rate`。基差率按期货价 / 现货价 - 1 计算，`project_basis` 的期货价取 `real_returns` 的未复权主力收盘价。
4. 读取 `alt/macro_anchors.parquet`（若存在），过滤 `trade_date <= cutoff` 且 `available_at <= trade_date + 18:00:00`，校验所有非空 `dxy_source_date < trade_date`，按 `market.close.index` 对齐。
5. 基于截断后的 `market` 调用 `build_endogenous_macro(market)`。
6. 调用 `load_quarterly_macro(as_of_date=cutoff, path=macro_context_path)`。

基差的采集、候选来源与发布流程见[滚动数据说明](ROLLING_DATA.md)。`spot_basis` 的 2024 年页面只经 Chrome CDP 采集，缺失日保留为空，`cs` 的补充基准价只进入 `project_basis`，两个基差面板使用同一 18 时时间锁。

---

## 4. 验收测试矩阵（`tests/test_phase3_macro.py`）

1. **DXY 滞后防时差泄露测试**：构造 5 天国内交易日与美盘 DXY，验证 `T` 日的 `dxy_lag1` 严格取自 `< T` 的最近 DXY 收盘价且 `dxy_source_date < trade_date`，修改 `T` 日 DXY 收盘价不影响 `T` 日 `dxy_lag1`。
2. **MacroAnchorLoader Mock 测试与幂等性**：注入 Mock `ak_module` 与 `dxy_fetcher`，验证外管局 ÷100 换算、中债 `cn_10y_1y_spread` 计算、最多 3 日向前填充（绝不向后填充）、重复 `sync()` 主键幂等去重。
3. **季度宏观情境时间锁测试**：验证真实 `data/macro_context/quarterly_macro.json` 通过全部 Schema 校验（覆盖 `2015-Q1 ~ 2026-Q3` 共 47 季度）；`as_of_date="2021-12-31"` 严格返回 28 季度（含 `2021-Q4`，不含任何 `2022+`）；`as_of_date="2021-12-30"` 不含 `2021-Q4`；`retrieve_macro_for_windows([("2018-07-01", "2019-03-31")], as_of_date="2021-12-31")` 精确命中 `2018-Q3 ~ 2019-Q1` 及最新季且绝不越界。
4. **内生宏观前缀截断逐比特不变性测试**：在合成市场中间日 `T` 截断输入 vs 全量计算后取 `[:T]`，断言 `endogenous_market` 和全部 `endogenous_sector` 面板 `assert_frame_equal(..., check_exact=True)` 逐比特一致！
5. **Phase3Context 完整防泄露与 `spot_basis` 18:00 截断测试**：验证 `available_at > trade_date + 18:00` 的晚到基差和宏观锚被屏蔽为 `NaN`；验证在临时研究库写入 `as_of_date` 之后的未来数据与修改后重跑 `load_phase3_context(tmp_path, as_of_date=T)`，返回的所有面板和季度宏观记录逐比特不变。
