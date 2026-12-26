"""Portable HTML and strict JSON, with no third-party assets or network calls."""

import json
from html import escape
from pathlib import Path

import numpy as np
import pandas as pd

from .engine import drawdown

BOOK = {"free": "理论连续", "limited": "受限连续", "integer": "十万整数"}
LABEL = {"train": "训练集", "validation": "验证集"}
PASS = {
    "performance": "绩效",
    "breadth": "普适性",
    "plateau": "参数高原",
    "incremental": "增量正交",
    "simplicity": "复杂度与换手",
}
COLORS = ["#1560aa", "#c66521", "#048276", "#994382", "#6f7d21", "#252944"]
STYLE = """
*{box-sizing:border-box}body{margin:auto;max-width:1220px;padding:3vw;color:#18324a;background:#f4f6f9;
 font:15px/1.65 system-ui,'Microsoft Yahei',sans-serif;font-variant-numeric:tabular-nums}
header{background:#132e44;color:white;padding:24px;border-radius:10px}h1,h2,h3,p{margin:8px 0}
h1{font-size:26px}h2{margin-top:35px}h3{margin-top:24px;font-size:17px}
article{background:white;padding:20px;border:1px solid #d9e3ed;border-radius:10px;margin-top:16px}
a{color:#98e1de;margin-right:30px}strong{color:#ffce88}small{color:#516880}
.wrap{overflow:auto;margin:10px 0}table{font-size:13px;border-collapse:collapse;width:100%;white-space:nowrap}
td,th{text-align:right;border-bottom:1px solid #dde4eb;padding:8px}td:first-child,th:first-child{text-align:left}
th{background:#eef3f8}details{padding:10px 0;border-bottom:1px solid #dde4eb}summary{cursor:pointer}
svg{width:100%;display:block;min-width:570px}span{margin-right:18px;font-weight:600}
@media print{article{break-inside:avoid}body{padding:0}details{display:block}}
"""


def fmt(x, spec=".2f"):
    return format(x, spec) if np.isfinite(x) else "—"


def pct(x):
    return fmt(x, ".2%")


def table(headers, rows):
    head = "".join(f"<th>{escape(str(v))}</th>" for v in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(str(v))}</td>" for v in row) + "</tr>" for row in rows
    )
    return f'<div class="wrap"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def chart(frame):
    if frame.empty:
        return "<p>样本不足，无法分层。</p>"
    low, high = frame.min().min(), frame.max().max()
    span = max(high - low, 1e-7)
    legend, lines = "", ""
    for (key, series), color in zip(frame.items(), COLORS):
        legend += f'<span style="color:{color}">● {escape(BOOK.get(key, key))}　{fmt(series.iloc[-1], ".3f")}</span>'
        pts = " ".join(
            f"{90 + 890 * i / max(len(series) - 1, 1):.2f},{16 + 170 * (high - y) / span:.2f}"
            for i, y in enumerate(series)
        )
        lines += f'<polyline points="{pts}" stroke="{color}" fill="none" stroke-width="1.8"/>'
    ticks = "".join(
        f'<path d="M90 {y}H980" stroke="#dae4ee"/><text x="6" y="{y + 4}">{high - span * k / 4:.4f}</text>'
        for k, y in enumerate(np.linspace(16, 186, 5))
    )
    dates = "".join(
        f'<text x="{90 + 890 * i / 4}" y="213" text-anchor="middle">{frame.index[round((len(frame) - 1) * i / 4)]:%Y-%m}</text>'
        for i in range(5)
    )
    return f'<div class="wrap">{legend}<svg viewBox="0 0 1020 225" fill="#4f647d" font-size="13">{ticks}{dates}{lines}</svg></div>'


def heatmap(matrix):
    html = '<div class="wrap"><table><tr><th>日净收益相关性</th>'
    html += "".join(f"<th>F{i + 1}</th>" for i in range(len(matrix))) + "</tr>"
    for i, (key, row) in enumerate(matrix.iterrows()):
        html += f"<tr><td>F{i + 1}　{escape(key)}</td>"
        for value in row:
            color = "26,151,138" if value >= 0 else "222,106,77"
            opacity = 0.55 * abs(value) if np.isfinite(value) else 0
            html += f'<td style="background:rgba({color},{opacity:.2f})">{fmt(value)}</td>'
        html += "</tr>"
    return html + "</table></div>"


def portfolio_section(result):
    books = result["portfolios"]
    nav = result["nav"]
    rows, years, periods = [], [], []
    for key, item in books.items():
        name = BOOK[key]
        s = item["stats"]
        rows.append(
            [
                name,
                fmt(s["final_nav"], ".4f"),
                pct(s["annual_return"]),
                fmt(s["sharpe"]),
                pct(s["max_drawdown"]),
                fmt(s["calmar"]),
                fmt(s["cost_cny"], ",.0f"),
                fmt(s["max_leverage"]),
                pct(s["max_margin"]),
                pct(s["max_sector"]),
                s["active_days"],
                s["frozen_position_days"],
                s["deferred_exits"],
            ]
        )
        for year, y in item["years"].items():
            years.append(
                [
                    year,
                    name,
                    pct(y["total"]),
                    fmt(y["sharpe"]),
                    pct(y["max_drawdown"]),
                    fmt(y["annual_turnover"]),
                ]
            )
        d = item["drawdown"]
        periods.append([name, d["peak"], d["trough"], d["recovery"], pct(d["depth"])])
    sector = pd.DataFrame({k: v["attribution"] for k, v in books.items()})
    return "".join(
        [
            table(
                [
                    "组合",
                    "期末净值",
                    "年化",
                    "夏普",
                    "最大回撤",
                    "卡玛",
                    "成本 / 元",
                    "杠杆峰值",
                    "保证金峰值",
                    "板块风险预算峰值",
                    "持仓天数",
                    "冻结品种日",
                    "缺报后平仓次数",
                ],
                rows,
            ),
            "<h3>扣费后净值</h3>",
            chart(nav),
            "<h3>水下曲线</h3>",
            chart(-drawdown(nav)),
            "<h3>整数仓相对偏差</h3>",
            table(
                ["对照组合", "年化跟踪误差", "期末净值差", "最大绝对净值差"],
                [
                    [
                        BOOK[k],
                        pct(t["annual_error"]),
                        fmt(t["terminal_gap"], ".4f"),
                        fmt(t["max_gap"], ".4f"),
                    ]
                    for k, t in result["tracking"].items()
                ],
            ),
            "<h3>最大回撤区间</h3>",
            table(["组合", "峰值日", "谷底日", "修复日", "深度"], periods),
            "<h3>分年度表现</h3>",
            table(["年份", "组合", "收益", "夏普", "最大回撤", "年化换手倍数"], years),
            "<h3>板块对区间收益的贡献</h3>",
            table(["板块", *BOOK.values()], [[k, *map(pct, row)] for k, row in sector.iterrows()]),
        ]
    )


def factor_section(result):
    rows, decisions, groups = [], [], []
    for name, item in result["factors"].items():
        ts, xs = item["ts"], item["xs"]
        rows.append(
            [
                name,
                pct(ts["annual_return"]),
                fmt(ts["sharpe"]),
                fmt(ts["sortino"]),
                fmt(ts["calmar"]),
                pct(ts["max_drawdown"]),
                pct(ts["win_rate"]),
                fmt(ts["payoff"]),
                fmt(ts["annual_turnover"]),
                fmt(xs["rank_ic"], ".3f"),
                fmt(xs["icir"], ".3f"),
                fmt(xs["monotonicity"]),
                xs["ic_days"],
            ]
        )
        if "gates" in item:
            failed = [PASS[k] for k, v in item["gates"].items() if not v]
            decisions.append(
                [
                    name,
                    pct(ts["profitable_ratio"]),
                    ts["profitable_sectors"],
                    *map(fmt, item["perturb"]),
                    fmt(item["corr"]),
                    fmt(item["vif"]),
                    item["depth"],
                    fmt(ts["daily_turnover"]),
                    "、".join(failed) or "全部通过",
                ]
            )
        groups.append(
            f"<details><summary>{escape(name)}　·　{len(xs['nav'])} 个有效分层日</summary>{chart(xs['nav'])}</details>"
        )
    html = table(
        [
            "因子",
            "年化",
            "夏普",
            "索提诺",
            "卡玛",
            "最大回撤",
            "胜率",
            "盈亏比",
            "年换手",
            "RankIC",
            "ICIR",
            "单调性",
            "IC 天数",
        ],
        rows,
    )
    if decisions:
        html += "<h3>训练集准入诊断</h3>" + table(
            [
                "因子",
                "盈利品种",
                "盈利板块",
                "−20% 夏普",
                "+20% 夏普",
                "最大 |ρ|",
                "VIF",
                "深度",
                "日换手",
                "未过项目",
            ],
            decisions,
        )
        html += "<small>诊断不用于筛选本次人工基准。无参考因子时相关性取 0，VIF 取 1。无定义的指标显示为 —。</small>"
    return (
        html
        + "<h3>相关性</h3>"
        + heatmap(result["correlations"])
        + "<h3>截面分层净值 · Q5 减 Q1 为 LS</h3>"
        + "".join(groups)
    )


def serialize(value):
    if isinstance(value, pd.DataFrame):
        return dict(
            columns=list(value.columns),
            index=[str(i) for i in value.index],
            values=serialize(value.to_numpy().tolist()),
        )
    if isinstance(value, dict):
        return {k: serialize(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [serialize(v) for v in value]
    if isinstance(value, np.generic):
        value = value.item()
    return None if isinstance(value, float) and not np.isfinite(value) else value


def write_report(results, directory: Path, *, demo: bool, check_symbols=None, assumptions=None):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / ("phase2_demo.html" if demo else "phase2_baseline.html")
    status = (
        "合成样例 · 仅作工程验证，不可用于业绩验收"
        if demo
        else "本地历史数据 · 覆盖范围、费率来源和回撤仍需复核"
    )
    payload = dict(demo=demo, results=results)
    if assumptions:
        payload.update(assumptions=assumptions, scope="research_scenario")
        status = "Phase 2 人工基准 · 含 2015 保守估算费用 · 工程与防泄露基线"
        if assumptions["exclude_dce_2015"]:
            status = "成本对照 · 不含大商所 2015 年 · 不用于正式验收"
        if assumptions["proxy_symbols"]:
            status = "敏感性分析 · 含第三方库存代理 · 不用于正式验收"
    if check_symbols is not None:
        status = f"真实数据接入检查 · 仅 {len(check_symbols)} 个品种 · 不用于业绩验收"
        payload.update(scope="integration_check_only", included_symbols=check_symbols)
    costs = results["train"]["costs"]
    parts = [
        f'<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>AlphaForge · {status}</title><style>{STYLE}</style><body>',
        f'<header>ALPHAFORGE　 /　 PHASE 02<h1>商品期货 CTA 基准与因子体检</h1><strong>{status}</strong><p><a href="#train">训练集 ↓</a><a href="#validation">验证集 ↓</a></p></header>',
        f"""<article>每段从十万元空仓开始，按次日开盘调整，单边计入 {costs["slippage_ticks_per_side"]} Tick 滑点及基准手续费的 {costs["commission_multiplier"]} 倍。
        理论连续仓使用输入样本中的全部品种，受限连续仓和整数仓使用相同准入条件。年化跟踪误差按日收益差的标准差乘 √252 计算。<br>
        TS 使用净收益，XS 使用次日开盘至收盘毛收益。单调性为分组序号与组均收益的秩相关。空缺表示样本不足或统计量无定义。
        板块风险预算峰值按单板块风险占组合总风险预算与实际总风险较大值计算，上限 35%。
        名人堂参考因子共 {results["train"]["reference_count"]} 个。</article>""",
    ]
    if assumptions:
        notes = (
            f"郑商所 2015 年前段有 {assumptions['estimated_rows']:,} 个品种日按单边保守上限估算，"
            "保证金采用当日结算参数。上限参照整个研究期的费用水平，仅用于成本压力测试。"
            "大商所及广期所部分费用来自第三方汇编。缺报期间暂停交易，持仓按上次价格暂估，"
            "原合约恢复可报价时按开盘价结算累计损益并平仓。缺报期间的回撤可能被低估。"
            "历史覆盖因品种而异，大商所缺官方仓单。"
        )
        if assumptions["dce_rows"]:
            notes += (
                f"大商所 2015 年另有 {assumptions['dce_rows']:,} 个品种日使用估算费率和保证金，"
                "按历史高位进行压力测试。早期缺失日线由合约级 5 分钟成交数据聚合。"
            )
        if assumptions["proxy_symbols"]:
            notes += (
                f"本场景另用 {len(assumptions['proxy_symbols'])} 个品种的 99qh 库存计算变化率，"
                "延迟一个交易日生效，与交易所仓单口径存在差异。"
            )
        parts.insert(2, f"<article><b>研究假设</b>　{notes}</article>")
    if check_symbols is not None:
        parts.insert(
            2,
            "<article>按历史数据完整性筛选品种，存在选择偏差。仓单覆盖不完全，滑点按交易日规则计算，缺少历史规则时使用配置值。部分手续费来自第三方汇编。大商所 2015 年的手续费和保证金含压力估算。</article>",
        )
    for key, result in results.items():
        coverage = result["coverage"]
        comparison = (
            "样例不验收"
            if demo
            else (
                "整数仓夏普参考对照：已达到 0.8"
                if result["integer_sharpe_at_least_08"]
                else "整数仓夏普低于 0.8（人工基线仅作 Phase 3 参照）"
            )
        )
        if check_symbols is not None:
            comparison = "仅检查数据接入"
        parts.append(f"""<h2 id="{key}">{LABEL[key]}　{result["start"]} 至 {result["end"]}</h2>
            <small>{result["days"]} 个交易日　·　{result["symbols"]} 个品种　·　展期 {coverage["carry_symbols"]} 个品种
            　·　仓单 {coverage["inventory_symbols"]} 个品种　·　{comparison}</small>""")
        parts.extend(
            [
                "<article>",
                portfolio_section(result),
                "</article><article><h2>人工基准因子</h2>",
                factor_section(result),
                "</article>",
            ]
        )
    path.write_text("".join(parts) + "</body></html>", encoding="utf-8")
    path.with_suffix(".json").write_text(
        json.dumps(serialize(payload), ensure_ascii=False, allow_nan=False),
        encoding="utf-8",
    )
    return path
