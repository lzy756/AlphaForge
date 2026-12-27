# 增量发布与回验

下列命令在仓库根目录分段运行。先检查 `$LASTEXITCODE`，任何一步失败均停止发布。使用本轮独有的备份目录，保留历史证据。不要在其他任务同时写入滚动库时发布。

## 1. 核对当前状态

读取 `data/processed/rolling/alt/project_basis.parquet` 和 `data/raw/rolling/spot8/verified/accepted_rows.csv`。确认后者与正式表中来源前缀为 `spot8_` 的键、价格及证据一致。若上次中断使候选领先于正式表，先比较差额及原始凭据，再决定恢复上次审批记录或继续验收。不能把中断的候选默认当作已发布历史。已有正式记录却缺失审批文件时先恢复备份。初次建库见 [滚动库说明](../../../../docs/ROLLING_DATA.md)。

```powershell
$py = '.\.venv\Scripts\python.exe'
$backup = Join-Path 'logs' ('spot8-' + (Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory -Path $backup -ErrorAction Stop
Copy-Item -LiteralPath 'data/raw/rolling/spot8/verified' -Destination $backup -Recurse -ErrorAction Stop
Copy-Item -LiteralPath 'data/processed/rolling/alt/project_basis.parquet','data/processed/rolling/alt/spot_basis.parquet' -Destination $backup -ErrorAction Stop
```

## 2. 合并候选与预演

先看每个来源的原始证据、交易日期、币种、产地、税费和异常值。下例仅适用于已核准列出的来源和品种。只补一个品种时缩小 `--add`，保留 `--approve` 中所有需要继承的历史品种。不要把新候选直接覆盖到 verified。后续 build 会改写 verified，正式发布仍需单独操作。

```powershell
& $py -B scripts/spot8_continuity.py combine --add 'agri:AP,pulse:CJ,pulse:b,peanut:PK,rubber:nr'
```

检查 `data/raw/rolling/spot8/combined/` 下的 `provenance.csv`、`conflicts.csv`、`rejected.csv` 和 `quotes.csv`。键为品种和交易日。工具保留已审批记录，再按来源顺序择取。精确重复可跳过，实质冲突要检查原文，不能按顺序直接认可。检查合并后所有旧键仍存在。

```powershell
& $py -B scripts/build_spot8_basis.py --approve 'combined:AP,combined:CJ,combined:PK,combined:b,combined:ao,combined:nr'
& $py -B scripts/publish_rolling_alt.py --basis --dry-run
```

核对 `verified/accepted_rows.csv`、`rejected_rows.csv` 和预演行数。逐条比对原始证据、本地主力合约、收盘价和公式，排除出版日错位、缺收盘价、单位错位及重复。未通过时保留失败现场，恢复本轮备份中的 verified，勿让未验收候选被下次发布自动读取。

## 3. 发布并比较

```powershell
& $py -B scripts/publish_rolling_alt.py --basis
& $py -B scripts/audit_rolling_lake.py
& $py -B scripts/spot8_continuity.py audit --start 2024-01-01 --basis (Join-Path $backup 'project_basis.parquet') --out-dir (Join-Path $backup 'before')
& $py -B scripts/spot8_continuity.py audit --start 2024-01-01 --out-dir reports/spot8_continuity
& $py -B -m pytest -q -p no:cacheprovider --tb=short
```

- 发布器会同时检查生意社和补充候选。若本轮仅补 spot8，正式 `spot_basis` 应不变，`project_basis` 应只增加核准的新键，旧行按键逐字段比对。仓单与 Phase 2 冻结数据不在本轮写入范围。
- 检查 `reports/rolling_audit.json` 以及前后两次 `summary.csv` 和 `gaps.csv`。查看首末日期、连续段和样本数，不以“有过一条报价”代表区间连续。
- 相同输入重放应新增零行。若时点、旧行或数据来源出现回退，停止下游使用，保留备份、差异和冲突明细，避免无条件覆盖后续工作。

## 4. 专项准入的官方日期序列（可选）

若公开官方 API 仅返回交易日与现货价（无逐行 `HH:MM:SS`），默认仍只停留在候选与重叠期审计，不写 `quotes.csv`。仅当重叠期价差、涨跌方向已核验且用户明确审批准入后，才执行显式构建并并入 `project_basis`（以 `ths_spotmap` 为例）：

```powershell
& $py -B scripts/spot8_ths_spotmap.py --build-approved-basis --approve-symbols b,PK,ao,nr --supersede-spot8-symbols PK,ao,nr
& $py -B scripts/publish_rolling_alt.py --basis --dry-run
& $py -B scripts/publish_rolling_alt.py --basis
```

- `b` 等与既有 `spot8` 同口径的品种走增量合并（合并容差内保留既有记录）；`PK,ao,nr` 等需用单一连续基准消除多源切换跳变的品种通过 `--supersede-spot8-symbols`（或读取同目录 `approved_audit.json`）在 `project_basis` 中受控替代 `spot8_*` 行。
- 发布器强制校验 `ths_spotmap_` 来源前缀、`approved_audit.json` 的行数/SHA-256 绑定以及被替代 `spot8_` 日期 100% 均有替代行，拒绝替代任何非 `spot8_` 主源（`spot_basis`、`100ppi`、`extra_spot`）。`data/raw/rolling/spot8/verified/accepted_rows.csv` 原样保留；无新增 100ppi 行时 `spot_basis.parquet` 行数与数值保持不变。二次 `--dry-run` 须确认最终行数零新增且 `dropped_existing_spot8_rows == 0`（因 `verified` 候选保留未删，`dropped_incoming_spot8_rows` 仍为被跳过的既有 `spot8` 候选行数）。
