# Phase 1 详细工程设计文档：期货专用数据底座（Data Lake, Rev 2）

> **对应阶段**：`ROADMAP.md` Phase 1（1.1 行情拉取器 / 1.2 双轨主力连续合成引擎 / 1.3 期货特色另类数据 / 1.4 数据完整性与防泄露单元测试）  
> **修订说明（Rev 2）**：已吸收 Codex (`gpt-6.2-sol`) 架构评审的全部 P0/P1 意见，锁定了合约全局唯一身份、长假日历感知退出、首日预热与缺腿不虚构、按时点（Point-in-Time `as_of`）复权重建、60m 夜盘交易日归属及统一分母两腿现金损益公式。

---

## 1. 目录与数据湖落盘布局

所有原始与加工数据统一落在 `data/`（已 `.gitignore`），报告落在 `reports/`：

```text
data/
├── raw/
│   ├── contract_meta.parquet          # 全合约元数据（主键 contract_key，防 CZCE 跨十年重名覆盖）
│   ├── daily/{symbol}.parquet         # 单品种全合约链日线（历史+活跃所有合约）
│   └── 60m/{symbol}.parquet           # 单品种主力连续 60m 辅助微结构 K 线（KQ.m，含夜盘交易日映射）
└── processed/
    ├── dominant_map.parquet           # 每日主力合约映射表（含确认日、计划执行日与状态）
    ├── signal_bars.parquet            # 信号轨：原始价 + 单次换月价差/比例 + 最新锚定复权快照（支持 as_of 无泄露重建）
    ├── real_returns.parquet           # 收益轨：统一分母两腿真实损益 + 换月滑点 + 名义价值/退出距日
    └── alt/
        ├── term_structure.parquet     # 期限结构（主力 vs 次主力年化展期收益率 roll_yield）
        ├── warehouse_receipts.parquet # 交易所注册仓单量及日变化（含 available_at）
        ├── broker_positions.parquet   # 前 20 会员净多空持仓及日变化（含 available_at）
        └── spot_basis.parquet         # 现货价格、主力基差与基差率（含 available_at）

reports/
├── data_quality_report.md             # Phase 1 数据质量、老/新品种覆盖率与 10w 动态可执行池报告
└── data_quality_summary.json          # 机器可读数据质量摘要
```

---

## 2. 模块划分与无重叠文件所有权

| 模块文件 | 职责 | 依赖关系 |
| :--- | :--- | :--- |
| `src/alphaforge/data/schemas.py` | 契约定义（Schema/主键/空表构造）、全局唯一合约键 `contract_key`、CZCE 3 位年份严格消歧、品种代码大小写规范化、交易日历与 60m 夜盘归属映射、原子化 Parquet 读写与幂等增量合并 | 仅依赖标准库、`pandas`、`pyarrow`、`alphaforge.config` |
| `src/alphaforge/data/tq_loader.py` | TqSdk 行情与合约元数据拉取器：全合约链日线、主力 60m（含 `bar_start_at`/`bar_end_at`/`available_at`）、元数据核验（对比 `universe.yaml`）、增量水位更新、重试与可注入测试客户端 | 依赖 `schemas.py`、`config.py`、`tqsdk`（延迟导入） |
| `src/alphaforge/data/rollover.py` | 双轨主力连续合成引擎：盘后确认 -> 次一计划交易日执行、日历感知交割/到期退出保护、首日预热、缺腿不虚构、统一分母两腿现金损益、以及 `reconstruct_as_of_signal_bars` 时点无泄露重建 | 依赖 `schemas.py`、`config.py`、`numpy`、`pandas` |
| `src/alphaforge/data/alt_loader.py` | 特色另类数据底座：自研全合约链展期收益率计算 + AkShare 仓单/前 20 席位/现货基差拉取（统一 `symbol` 映射、`available_at`、重试与增量落盘） | 依赖 `schemas.py`、`config.py`、`akshare`（延迟导入） |
| `src/alphaforge/data/quality.py` | 数据完整性检查、防泄露校验、老品种（≥8 年）与新品种（自挂牌）分层统计、10w 动态可执行池判定与 Markdown/JSON 质量报告生成 | 依赖 `schemas.py`、`config.py` |
| `src/alphaforge/data/__init__.py` | 统一导出 Phase 1 公共 API | 导出上述模块公共符号 |
| `scripts/sync_data.py` | 统一 CLI 入口：支持 `--mode full|incremental|rebuild-only`、`--symbols`、`--start-date`、`--skip-tq`、`--skip-alt`、`--skip-60m`、`--report-only`，记录端到端耗时与增量统计 | 编排调用上述模块 |
| `tests/test_data_integrity.py` | 全面单元测试与防泄露回归测试（含长假 `35->24` 天、夜盘归属、CZCE 跨十年消歧、缺腿不虚构、`as_of` 前缀截断不变性、增量幂等性） | 测试所有上述模块 |

---

## 3. 核心数据结构、合约身份与时间规范

### 3.1 全局唯一合约身份与退出截止日（解决 CZCE 跨十年重名与 INE 提前到期）
- **全局唯一主键 `contract_key`**：`f"{exchange}.{symbol}.{delivery_year:04d}{delivery_month:02d}"`（如 `CZCE.TA.202701`、`CZCE.TA.201701`、`SHFE.rb.202701`），供应商原始代码保留在 `instrument_id` 列（如 `CZCE.TA701`）。
- **CZCE 3 位年份严格消歧**：
  - 优先直接使用 TqSdk 元数据的 `delivery_year` 与 `delivery_month`。
  - 无元数据时，必须根据该合约实际观测到的行情日期区间 `[min_trade_date, max_trade_date]` 交叉消歧（严禁使用“查询当天”给历史合约定年！）：唯一合法年份满足 `min_trade_date <= delivery_month_start + 31d` 且 `delivery_month_start - max_trade_date <= 450d`（期货合约上市至交割通常不超过 12–14 个月）；若出现零解或多解冲突，返回 `None` 并隔离告警。
- **退出截止日 `exit_cutoff_date`**：
  - `delivery_month_start = date(delivery_year, delivery_month, 1)`
  - 若合约元数据提供了 `last_trade_date`（即 TqSdk `expire_datetime` 转 `Asia/Shanghai` 日期），则：
    $$\text{exit\_cutoff\_date} = \min(\text{delivery\_month\_start},\; \text{last\_trade\_date})$$
    （例如 INE 原油 `sc` 最后交易日在交割月前一个月，取 `min` 确保绝不晚于最后交易日退出；普通品种最后交易日在交割月内，取 `min` 即交割月首日）。
  - `days_to_exit(contract, trade_date) = (exit_cutoff_date - trade_date).days`。

### 3.2 时区与 60m 夜盘交易日归属铁律
- **日线交易日 `trade_date`**：TqSdk 日线 `datetime` 为 UTC 纳秒时间戳，必须先 `pd.to_datetime(ns, unit="ns", utc=True).dt.tz_convert("Asia/Shanghai")`，再取本地日期并存为无时区 `datetime64[ns]`（`YYYY-MM-DD 00:00:00`）。
- **60m K 线时间与夜盘归属**：
  - 保留 `bar_start_at`（Asia/Shanghai 本地时间）、`bar_end_at = bar_start_at + 60min`、`available_at = bar_end_at`（任何信号只能消费 `available_at <= decision_at` 的已完成 Bar）。
  - `trade_date` 由 `infer_futures_trade_date(bar_start_at, trading_calendar=None)` 确定：
    - 白盘（`08:00 <= hour < 18:00`）：归属当日自然日；
    - 夜盘前半夜（`hour >= 18:00`，如 21:00–23:59）：归属 **下一个计划交易日** `next_scheduled_trading_date(calendar_date, trading_calendar)`（周五夜盘归属下周一，长假前若停夜盘则无该时段 Bar）；
    - 夜盘跨午夜段（`hour < 06:00`，如 00:00–02:30）：若当日自然日是交易日则归属当日（与前一晚 21:00 同属一个交易日），若当日为周末/休市日（如周六 00:00–02:30）则顺延至下一个计划交易日（周一）。

### 3.3 品种代码规范化（`normalize_symbol_code`）
- 统一以 `universe.yaml` 的键为权威标准（如 `rb`, `m`, `si`, `sc` 小写，`TA`, `MA`, `FG`, `SA`, `RM` 大写）。
- `normalize_symbol_code(raw_code, universe)` 通过大小写不敏感映射表将 AkShare 返回的全大写代码（如 `RB` -> `rb`、`SI` -> `si`、`TA` -> `TA`）统一映射为标准 `symbol`，并在另类表中保留 `raw_symbol`。

### 3.4 Parquet Schema 契约

1. **`data/raw/contract_meta.parquet`**（主键：`contract_key`）：
   `contract_key (string)`, `instrument_id (string)`, `symbol (string)`, `exchange (string)`, `delivery_year (int32)`, `delivery_month (int32)`, `delivery_month_start (datetime64[ns])`, `last_trade_date (datetime64[ns])`, `exit_cutoff_date (datetime64[ns])`, `multiplier (float64)`, `tick_size (float64)`, `upper_limit (float64)`, `lower_limit (float64)`, `expired (bool)`, `updated_at (datetime64[ns])`。
2. **`data/raw/daily/{symbol}.parquet`**（主键：`["trade_date", "contract_key"]`）：
   `trade_date (datetime64[ns])`, `symbol (string)`, `contract_key (string)`, `instrument_id (string)`, `delivery_year (int32)`, `delivery_month (int32)`, `open (float64)`, `high (float64)`, `low (float64)`, `close (float64)`, `volume (float64)`, `open_interest (float64)`, `upper_limit (float64)`, `lower_limit (float64)`。
3. **`data/raw/60m/{symbol}.parquet`**（主键：`["bar_start_at", "symbol"]`）：
   `bar_start_at (datetime64[ns])`, `bar_end_at (datetime64[ns])`, `available_at (datetime64[ns])`, `trade_date (datetime64[ns])`, `symbol (string)`, `instrument_id (string)`, `open (float64)`, `high (float64)`, `low (float64)`, `close (float64)`, `volume (float64)`, `open_interest (float64)`。
4. **`data/processed/dominant_map.parquet`**（主键：`["trade_date", "symbol"]`）：
   `trade_date (datetime64[ns])`, `symbol (string)`, `dominant_contract_key (string)`, `dominant_contract (string)`, `delivery_year (int32)`, `delivery_month (int32)`, `exit_cutoff_date (datetime64[ns])`, `days_to_exit (int32)`, `is_warmup (bool)`, `is_roll_day (bool)`, `prev_contract_key (string)`, `prev_contract (string)`, `roll_reason (string)`, `signal_confirm_date (datetime64[ns])`, `status (string)`。
   - `status` 取值：`"warmup"` / `"ok"` / `"missing_bar"` / `"no_eligible_contract"`。
   - `roll_reason` 取值：`""` / `"warmup_init"` / `"oi_vol_confirm"` / `"delivery_force"` / `"missing_bar_roll"`。
5. **`data/processed/signal_bars.parquet`**（主键：`["trade_date", "symbol"]`）：
   `trade_date (datetime64[ns])`, `symbol (string)`, `dominant_contract_key (string)`, `dominant_contract (string)`, `open_raw (float64)`, `high_raw (float64)`, `low_raw (float64)`, `close_raw (float64)`, `roll_diff (float64)`, `roll_ratio (float64)`, `open_adj (float64)`, `high_adj (float64)`, `low_adj (float64)`, `close_adj (float64)`, `close_ratio_adj (float64)`, `cum_diff_offset (float64)`, `volume (float64)`, `open_interest (float64)`, `is_roll_day (bool)`, `is_warmup (bool)`, `status (string)`。
6. **`data/processed/real_returns.parquet`**（主键：`["trade_date", "symbol"]`）：
   `trade_date (datetime64[ns])`, `symbol (string)`, `dominant_contract_key (string)`, `dominant_contract (string)`, `prev_contract_key (string)`, `prev_contract (string)`, `is_warmup (bool)`, `is_roll_day (bool)`, `gross_ret (float64)`, `roll_cost (float64)`, `real_ret (float64)`, `return_status (string)`, `close_raw (float64)`, `multiplier (float64)`, `notional_per_lot (float64)`, `turnover_est_cny (float64)`, `days_to_exit (int32)`。
   - `return_status` 取值：`"warmup"` / `"ok"` / `"roll_ok"` / `"missing_old_leg"` / `"missing_new_leg"` / `"invalid_price"` / `"missing_bar"`。
7. **`data/processed/alt/` 四张表**（主键均为 `["trade_date", "symbol"]`，且全部包含 `available_at (datetime64[ns])` 与 `source (string)`）：
   - `term_structure.parquet`: `trade_date`, `symbol`, `near_contract_key`, `near_contract`, `far_contract_key`, `far_contract`, `near_close`, `far_close`, `days_between`, `roll_yield`, `available_at`, `source`
   - `warehouse_receipts.parquet`: `trade_date`, `symbol`, `raw_symbol`, `warehouse_receipt`, `receipt_chg`, `available_at`, `source`
   - `broker_positions.parquet`: `trade_date`, `symbol`, `raw_symbol`, `aggregation_scope`, `long_oi_top20`, `short_oi_top20`, `long_oi_chg_top20`, `short_oi_chg_top20`, `broker_net_long`, `broker_net_long_chg`, `vol_top20`, `available_at`, `source`
   - `spot_basis.parquet`: `trade_date`, `symbol`, `raw_symbol`, `spot_price`, `near_contract`, `near_price`, `dom_contract`, `dom_price`, `near_basis`, `dom_basis`, `near_basis_rate`, `dom_basis_rate`, `available_at`, `source`

---

## 4. 核心算法细节（`rollover.py`）

### 4.1 严格因果主力切换状态机（`build_dominant_map`）
输入：`raw_daily`（单品种全合约日线）、`contract_meta`（可选，提供 `last_trade_date`）、`trading_calendar`（可选，已公布的交易所交易日历序列）、`roll_confirm_days=2`、`min_days_to_delivery_month=30`。

1. **计划下一交易日函数**：`planned_next_date = next_scheduled_trading_date(t_k, trading_calendar)`。
   - 若提供 `trading_calendar`（仅包含交易所预先公布的计划交易日，而非事后行情表！），直接取 `> t_k` 的最小计划交易日；
   - 未提供时，取下一个工作日（周一至周五）。
   - **长假保护**：例如 2026-02-13（春节前最后交易日），计划下一交易日为 2026-02-24；若某 2026-03 合约在 2026-02-13 距退出日为 16 天或某 2026-04 合约在 2026-02-13 距退出日 35 天、在 2026-02-24 仅剩 24 天（`< 30` 天），盘后检查 `days_to_exit(cur, planned_next_date) < 30` 即可在 2026-02-13 盘后触发强制移仓，彻底避免长假后被动违规！
2. **首日预热（$t_0$）**：
   - 在 $t_0$ 当日有有效收盘价（`close > 0`）且 `days_to_exit(c, planned_next_date(t_0)) >= min_days_to_delivery_month` 的合约中，按确定性排序 `(-open_interest, -volume, delivery_year, delivery_month, contract_key)` 选出初始主力 `cur`；若无满足 30 天条件者，退化按最远交割月再按 OI 最大选择。
   - 在 $t_0$ 记录 `is_warmup = True`、`status = "warmup"`、`roll_reason = "warmup_init"`、`is_roll_day = False`（**绝不在 $t_0$ 产生任何收益**）。
3. **交易日 $t_k$（$k \ge 1$）**：
   - 当日生效主力 `active_key` 为前一日 $t_{k-1}$ 盘后锁定的 `scheduled_next_key`（**绝对禁止用 $t_k$ 当日行情倒改 $t_k$ 的生效主力**！）。
   - 检查 `active_key` 在 $t_k$ 是否有有效行情：
     - 若缺失或 `close <= 0`：记录 `status = "missing_bar"`（保留 `active_key`，绝不倒填当日活跃合约！），并标记在 $t_k$ 盘后强制寻找合法远月计划于 $t_{k+1}$ 移仓（`next_reason = "missing_bar_roll"`）。
     - 若正常：记录 `status = "ok"`。
   - **盘后决策 $t_{k+1}$ 的计划主力 `scheduled_next_key`**：
     - 设 `next_cal_date = next_scheduled_trading_date(t_k, trading_calendar)`。
     - 合法远月候选集 $\mathcal{C}_{\text{fwd}}(t_k)$：当日在 $t_k$ 有有效行情（`close > 0`）、`(delivery_year, delivery_month) > (cur_y, cur_m)`（严格单向远月）、且 `days_to_exit(c, next_cal_date) >= min_days_to_delivery_month`。
     - **优先级 1（缺行情恢复或交割/到期强制保护）**：若当日 `status == "missing_bar"` 或 `days_to_exit(cur, next_cal_date) < min_days_to_delivery_month`：
       - 若 $\mathcal{C}_{\text{fwd}}(t_k)$ 非空，按 `(-open_interest, -volume, delivery_year, delivery_month, contract_key)` 选出最优远月作为 `scheduled_next_key`，`scheduled_reason = "missing_bar_roll"` 或 `"delivery_force"`，清空 `confirm_streak`；
       - 若 $\mathcal{C}_{\text{fwd}}(t_k)$ 为空，记录告警状态并在下一日无合法候选时保留旧约/标记 `no_eligible_contract`。
     - **优先级 2（OI + Volume 连续 $K$ 日双确认）**：
       - 对每个远月候选 $c \in \mathcal{C}_{\text{fwd}}(t_k)$：若当日 `oi(c) > oi(cur)` 且 `vol(c) > vol(cur)`，则 `new_streak[c] = confirm_streak.get(c, 0) + 1`；否则归零（未在当日出现的候选自动清零，严格连续交易日）。
       - 对所有达到 `new_streak[c] >= roll_confirm_days` 的候选，按 `(-open_interest, -volume, delivery_year, delivery_month, contract_key)` 取第一名作为 `scheduled_next_key`，`scheduled_reason = "oi_vol_confirm"`，清空 `confirm_streak`。
     - 否则保持 `scheduled_next_key = cur`，更新 `confirm_streak = new_streak`。

### 4.2 信号轨与时点无泄露重建（`build_signal_bars` & `reconstruct_as_of_signal_bars`）
- 在每个换月执行日 $t_k$（`is_roll_day == True`，由 `prev_contract_key` 换至 `dominant_contract_key`，确认日为 $t_{k-1}$）：
  - 在确认日 $t_{k-1}$ 获取同日两腿收盘价 `p_old = close(old, t_{k-1})`、`p_new = close(new, t_{k-1})`（两者均已在 $t_{k-1}$ 盘后完全可用！）。
  - 若两者均有限且 `> 0`：`roll_diff = p_new - p_old`，`roll_ratio = p_new / p_old`。
  - 若缺失（例如 `new` 在 $t_{k-1}$ 无交易），则记 `roll_diff = 0.0`、`roll_ratio = 1.0` 并在 `status` 标记缺价（绝不使用 $t_k$ 未来收盘价反推 $t_{k-1}$ 价差）。
- `build_signal_bars` 产出包含 `roll_diff` / `roll_ratio` 与最新锚定 `open_adj..close_adj` / `close_ratio_adj` 的完整表。
- **`reconstruct_as_of_signal_bars(signal_bars, as_of_date)`**：
  - 截取 `trade_date <= as_of_date`，仅使用 `trade_date <= as_of_date` 的 `roll_diff` / `roll_ratio` 从 `as_of_date` 倒推生成 `open_adj..close_adj` 与 `close_ratio_adj`（在 `as_of_date` 处 `cum_diff_offset == 0.0`）。
  - 保证任何在 `as_of_date` 计算的价差类与比例类因子，在追加任意未来数据后 **逐比特完全不变**！

### 4.3 收益轨统一分母两腿现金损益（`build_real_returns`）
从 `settings.yaml` 读取 `backtest.slippage_ticks_per_side`（默认 `1.5`），校验非负；从 `contract_meta` / `universe.yaml` 获取 `multiplier` 与 `tick_size`。

- **首日 $t_0$（`is_warmup == True`）**：`gross_ret = NaN`, `roll_cost = 0.0`, `real_ret = NaN`, `return_status = "warmup"`。
- **当日 `status == "missing_bar"`**：`gross_ret = NaN`, `roll_cost = NaN`, `real_ret = NaN`, `return_status = "missing_bar"`。
- **非换月日 $t_k$**：取同合约 `p_prev = close(C, t_{k-1})`, `p_curr = close(C, t_k)`：
  - 若 `p_prev > 0` 且 `p_curr > 0`：`gross_ret = p_curr / p_prev - 1.0`, `roll_cost = 0.0`, `real_ret = gross_ret`, `return_status = "ok"`；
  - 否则置 `NaN` 与 `"invalid_price"`。
- **换月执行日 $t_k$**（前一日为 `old_c` 乘数 $m_o$ 最小变动 $d_o$，当日为 `new_c` 乘数 $m_n$ 最小变动 $d_n$）：
  - 严格要求旧腿 `close_old_prev > 0`, `open_old_curr > 0` 与新腿 `open_new_curr > 0`, `close_new_curr > 0` 全部有限且为正：
    - 统一分母（昨日旧仓单手名义价值）：$B_{t-1} = m_o \cdot \text{close}_{\text{old}, t-1}$
    - 两腿现金毛损益：$\text{gross\_pnl} = m_o (\text{open}_{\text{old}, t} - \text{close}_{\text{old}, t-1}) + m_n (\text{close}_{\text{new}, t} - \text{open}_{\text{new}, t})$
    - 两腿滑点损耗（平旧 1 边 + 开新 1 边）：$\text{slip\_cny} = s \cdot (d_o m_o + d_n m_n)$
    - 输出：`gross_ret = gross_pnl / B_{t-1}`，`roll_cost = slip_cny / B_{t-1}`，`real_ret = (gross_pnl - slip_cny) / B_{t-1}`，`return_status = "roll_ok"`。
  - 若旧腿缺失/非正：绝不虚构收益！置 `gross_ret = NaN`, `roll_cost = NaN`, `real_ret = NaN`, `return_status = "missing_old_leg"`。
  - 若新腿缺失/非正：同上置 `NaN`, `return_status = "missing_new_leg"`。

---

## 5. 特色另类数据（`alt_loader.py`）与质量报告（`quality.py`）

1. **期限结构（`term_structure.parquet`）**：
   - 本地全合约链自算为主源：以 `dominant_map` 当日主力为 `near_contract`，取交割年月严格大于主力且当日 `close > 0`、`open_interest` 最大的远月合约为 `far_contract`。
   - $\Delta T = (\text{delivery\_month\_start}(\text{far}) - \text{delivery\_month\_start}(\text{near}))\text{.days} > 0$，
     $$\text{roll\_yield} = \frac{\ln(P_{\text{near}}) - \ln(P_{\text{far}})}{\Delta T / 365.0}$$
   - `available_at` 设为 `trade_date + 15:30:00`（盘后可用）。
2. **仓单 / 前 20 席位 / 现货基差**：
   - 分别封装 AkShare `futures_receipt`、`futures_rank_sum_daily`、`futures_spot_price_daily`，按 90 天分块拉取、指数退避重试（3 次）、抑制非交易日 `UserWarning`，通过 `normalize_symbol_code` 统一为 `universe.yaml` 标准代码，保留 `raw_symbol`，记录 `available_at`（默认交易日 `18:00:00`，确保只能用于次日/当晚盘后决策）。
   - `broker_positions` 显式标记 `aggregation_scope = "variety_total"`（当取 `symbol == variety` 汇总行时）或 `"contract_sum"`（当退化为多合约求和时）。
3. **质量报告（`quality.py`）**：
   - 分层统计研究池覆盖度：总覆盖品种数、成熟品种（上市满 8 年）覆盖深度、近年新品种（如 `ao`/`br`/`si`/`lc`/`lu`）自上市以来有效覆盖率，避免把新品种上市不足 8 年误判为数据缺失。
   - 按原因分类统计异常行数（`warmup` / `missing_bar` / `missing_old_leg` / `missing_new_leg` / `invalid_price` / `jump_alert`）。
   - 10w 动态可执行池判定（全部基于 `settings.yaml`）：
     - `notional_per_lot <= max_contract_notional_cny`（65,000 元）
     - `avg_turnover_est_20d_cny >= min_daily_turnover_cny`（5 亿元，明确标注为估算成交额）
     - `days_to_exit >= min_days_to_delivery_month`（30 天）
   - 核验 `contract_meta.parquet` 与 `universe.yaml` 的 `multiplier`、`tick_size` 差异。

---

## 6. 单元测试与验收矩阵（`tests/test_data_integrity.py`）

必须全部覆盖且离线毫秒级通过：
1. **时区与夜盘归属测试**：UTC 纳秒转 Asia/Shanghai 日期无 -1 天偏移；周五 21:00 与周六 01:00 60m Bar 正确归属下周一交易日；周二 01:00 归属周二交易日。
2. **CZCE 3 位年份消歧与跨十年唯一主键测试**：`CZCE.TA701` 在 2016–2017 行情区间解析为 `CZCE.TA.201701`，在 2026–2027 行情区间解析为 `CZCE.TA.202701`，元数据互不覆盖。
3. **主力切换规则与确定性排序测试**：连续 2 日 OI+Vol 双超越才切换；仅 1 日或单指标不切换；单向远月永不回切；缺报日重置连续计数。
4. **长假感知强制退出与 INE 提前最后交易日测试**：构造春节长假 `2026-02-13` -> `2026-02-24`，某合约节前 `days_to_exit = 35`、节后 `24`（`< 30`），验证 2026-02-13 盘后立即触发 `delivery_force`；验证 `last_trade_date < delivery_month_start`（如 `sc`）按更早者退出。
5. **首日预热、缺腿不虚构与统一分母两腿损益测试**：首日 `is_warmup=True` 且 `real_ret` 为 `NaN`；换月跳空 +10% 场景下 `gross_ret` 精确等于两腿现金损益除以昨日旧仓名义价值、`roll_cost` 与 `real_ret` 精确匹配；旧腿缺失时返回 `NaN` 与 `missing_old_leg`，绝不虚构收益。
6. **前缀截断防泄露与 `as_of` 重建不变性测试**：在中间日 $T$ 截断数据重跑全流程，断言 `[0..T]` 的 `dominant_map`、`real_returns` 以及 `reconstruct_as_of_signal_bars(full, T)` 与截断版 **100% 一致**。
7. **期限结构展期收益率与品种代码规范化测试**：Backwardation > 0、Contango < 0 与公式精度 `< 1e-10`；`RB -> rb`、`SI -> si`、`TA -> TA`。
8. **增量合并幂等性与质量报告/10w 池过滤测试**：重复写入无重复主键、同键修订以最新覆盖；质量报告正确剔除原油 `sc` 等大合约并输出 Markdown 与 JSON。
