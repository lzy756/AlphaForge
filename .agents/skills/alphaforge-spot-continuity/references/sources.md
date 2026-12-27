# 国内品种报价选取

先用 `scripts/spot8_continuity.py audit` 确定缺口，再找覆盖对应年月的源。以下是 AlphaForge 已验证的口径。若改基准，要单列新序列，先比较重叠期的单位、价差及方向。相同品种名称不代表同一报价。

| 品种 | 可复用的路径与检索词 | 容易混入的数据 |
|---|---|---|
| AP 苹果 | 中果网 pingguo7.cn，山东烟台栖霞纸袋晚富士 80# 一二级。按原文单位转换，元/斤乘 2000。区间取中点，按原解析器对同日候选取中位数 | 75#、统货、三级、冰雹果及早熟果。整页可能同时报价多种等级 |
| CJ 红枣 | 华泰期货果蔬品日报，检索“现货方面，河北一级灰枣现货价格”，查新浪财经的 roll、fmnews、rese 历史页面。元/公斤乘 1000，按发布日使用 | 交易市场一级可能对应期货二级。正文另列的崔尔庄到货、广东批发价和周均价不混入 |
| PK 花生 | 银河期货黑色农产品早评中的“全国期货交割标准一级油料米均价”。查同花顺与新浪公开转载，按发布日使用 | 全国油厂均价、通货米、白沙花生仁、山东均价、合同报价区间 |
| ao 氧化铝 | 上海有色网 SMM 山西氧化铝指数。核对快讯标题、摘要报价日和发布时间 | 全国指数、其他省份、电解铝、18 时后发布的晚报 |
| b 豆二 | 日照港进口大豆港口分销价。可检索粮油公报与同花顺“进口大豆港口价格汇总”。看港口行和分销价列，并使用页面与最后更新时间中较晚者 | 青岛港、豆粕、巴西完税成本、涨跌列、前日价、盘后更新 |
| nr 20 号胶 | 隆众资讯在我的钢铁网的山东青岛市场 20 号胶下午行情，取青岛库内泰标 STR20 人民币参考价。文华财经日报另查第二张图的规格，核对青岛保税区 STR20 | 外盘 CIF、近月船货、混合胶、人民币与美元错列。文华日报的基差符号与项目相反 |
| lu 低硫燃料油 | 浙江国际大宗商品交易中心舟山保税船燃双边报价，检查 `bonded/lu_spreads.csv` 的实际发布时间、买卖两侧与升贴水 | [报价机制](https://obor.nea.gov.cn/detail2/17755.html)采用期货基准加升贴水。两侧减升贴水所得基准应一致。保留为独立研究数据，不进入现货基差 |
| sc 原油 | `bonded/references.csv` 分系列保留迪拜日度价、到岸周指数和月度数据。新现货来源须核对可交割油种、境内保税地点、币种、运费与每桶计价 | 阿曼 FOB、迪拜美元价、综合到岸指数点数和期货主力都不能直接作境内保税现货 |

## 快速恢复

从根目录用项目虚拟环境运行 `scripts/` 下的脚本。以下是缓存重算方式，会写入对应原始目录。检查缓存完整性和 `--help` 后再执行，留意历史脚本中固定的截止日期、最大页数和种子覆盖范围。更新日期前先确认已有相应行情。旧列表页可能因新增文章而移动，先核验页面日期、文章 URL 与缓存映射。

| 任务 | 缓存重算 | 扩充来源 |
|---|---|---|
| 栖霞历史 | `spot8_ap_history.py --parse-only` | 去掉只解析选项，用 `--ap-min-date` 和 `--ap-max-pages` 控制历史深度。早于目标窗口后停止 |
| 日照港、河北灰枣 | `spot8_pulse.py`、`spot8_b_port.py`、`spot8_cj_hist.py` | 豆二可用 `spot8_b_port.py --fetch` 同步兼容桌面 `/YYYYMMDD/c*.shtml` 与历史 `/m*_futures/`（2024–2025 旧页常仅保留后者），种子放 `config/spot8_seeds/b_port.txt`；红枣可用 `spot8_cj_hist.py --fetch` 解析新浪与同花顺双源华泰日报，取发布/修改时间较晚者，种子放 `cj_hist.txt` |
| 全国一级油料米 | `spot8_peanut.py --no-write`、`spot8_pk_spot.py` | 先核对原文中的“期货交割标准”，向 `peanut.txt` / `pk_yinhe.txt` 追加公开链接并 `--fetch` 补缺页（相同文号只计一次）。同花顺 `各地区花生现货价格汇总`（临沂含油≥45%）由 `spot8_pk_spot.py` 单列至 `series_10jqka_linyi45.csv` 与 `overlap_audit.json`，不混入 `quotes.csv` |
| 青岛泰标胶 | `spot8_rubber.py --offline`、`spot8_nr_hist.py` | 优先用 `spot8_nr_hist.py --scan-list --fetch` 直扫我的钢铁网公开分页 `nenghua.mysteel.com/list/article/pa8519a06020105aaaaa{1..10}.html`（无需搜索引擎，种子写入 `nr_hist.txt`）；近约 90 天登录截断页自动归入 `references.csv`，列表受限时立即停止续抓 |
| 早期公报与氧化铝 | `spot8_metals.py --offline`、`spot8_ao_smm.py` | `spot8_metals.py` 含两个品种，避免单品种覆盖。SMM 补采优先用 `spot8_ao_smm.py --fetch` 拉取完整详情页 `news.smm.cn/live/detail/{nid}`（避免搜索摘要截断丢失 `SMM山西氧化铝指数`），兼容同句已明示 `元/吨` 时的 `/吨` 简写，自动将 2026 年 2–4 月跨年误标 `2025年` 归入 `references.csv`（`explicit_year_mismatch`） |
| 同花顺官方现货地图 | `spot8_ths_spotmap.py` | `--fetch` 拉取免登录接口 `fupage.10jqka.com.cn/futgwapi/api/market/spot_map/v1/get_city_spot`（覆盖 `PK` 临沂、`b` 日照港、`ao` 山西、`nr` 泰国、`lu` 舟山 2021–2026 日度序列）并生成 `overlap_audit.json`。默认模式仅输出 `references.csv` 与 `candidate_series.csv`，严禁伪造时刻入 `quotes.csv`；获明确专项审批后，可加 `--build-approved-basis --approve-symbols b,PK,ao,nr --supersede-spot8-symbols PK,ao,nr` 离线生成 `approved_project_basis.parquet` 与 `approved_audit.json`（18 时锁，`ths_spotmap_<symbol>_<location>`） |
| 早报、综合表与能源 | `spot8_farms.py`、`spot8_screened.py`、`spot8_bonded.py --parse-only` | 先核对各自的 HTML、图片与发布时间，再决定准入。只在确需重建对应来源时执行 |

公开网页优先复用站点自有分页列表或公开接口；必须走搜索引擎时按月分段检索、文章链接或文号去重、串行限速并复用本地证据。优先能核实价格列与发布时间的原始公告，且同时存在发布与更新/修改元数据时须取较晚者校验 `<= 18:00:00`。搜索摘要只用来定位文章。遇到验证码、明确拒绝访问、会员截断立即停止该来源（如 `cnpeanut.com` 正文需会员、`99qh.com` `spot/trend` 返回 `401`、`so.com` 高频触发验证均应直接停用），改查可公开验证的独立来源。生意社 100ppi 采用项目的本机 Chrome/CDP 流程。不同目录的 `quotes.csv` 都是候选，不能直接拼接或把所有来源自动批准。

## 新工作区没有缓存时

先确认主力行情、滚动库及历史审批文件是否存在。只有代码和种子清单时，优先从原工作区恢复对应版本的 `data/raw/rolling/spot8/` 和 `data/processed/rolling/`。仅有链接无法保证过往文章仍可读取。恢复后按报价证据路径抽查原文，再做离线重算。

如果只能从公开来源重建，在已获准采集的情况下，先建行情日历，再按品种逐个恢复来源。初始花生清单与增量清单分开。仅在缺少原始清单时执行以下操作，保留已有的人工扩展。

```powershell
$seed = 'data/raw/rolling/spot8/screened/pkmore.txt'
if (!(Test-Path -LiteralPath $seed)) {
    New-Item -ItemType Directory -Path (Split-Path $seed) -Force -ErrorAction Stop
    Copy-Item -LiteralPath 'config/spot8_seeds/screened_pk.txt' -Destination $seed -ErrorAction Stop
}
```

先核对 `farms`、`coastal`、`unified` 等上游文件，随后运行 `spot8_screened.py --fetch-pk`。只有确认从未发布过历史时才使用初始建库命令。有正式数据但缺历史证据时，单独记录待恢复的键，避免用残缺重建结果替换旧表。
