"""Offline verification and cache-validity tests for Chrome basis caching."""

from __future__ import annotations

import datetime as dt
import hashlib
import importlib.util
import json
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _load_script(name: str):
    path = PROJECT_ROOT / "scripts" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_test_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cbc = _load_script("cache_basis_chrome")


def _page_html(
    *,
    header_date: str = "2024年01月03日",
    title_date: str = "2024年01月03日",
    include_main_table: bool = True,
    include_rows: bool = True,
    body_note: str = "",
) -> str:
    title = f"{title_date}商品期货现货价格对比 - 100ppi"
    main_table = ""
    if include_main_table:
        rows = (
            "<tr><td>螺纹钢</td><td>3900</td><td>3880</td><td>3890</td>"
            "<td>-10</td><td>-0.26%</td><td>备注</td></tr>"
            if include_rows
            else '<tr><td colspan="7">暂无数据</td></tr>'
        )
        main_table = f"""
        <table>
          <tr><th>商品</th><th>现货价格</th><th>最近合约</th><th>主力合约</th>
              <th>基差</th><th>基差率</th><th>备注</th></tr>
          {rows}
        </table>
        """
    return f"""<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><title>{title}</title></head>
<body>
{body_note}
<table><tr><td>{header_date} 15:30 单位：元/吨</td></tr></table>
{main_table}
</body>
</html>
"""


def test_verify_page_accepts_valid_fixture_and_timestamp() -> None:
    day = dt.date(2024, 1, 3)
    result = cbc.verify_page(_page_html(), day)

    assert result["status"] == "ok"
    assert result["error"] == ""
    assert result["page_date"] == "2024-01-03"
    assert result["page_publish_time"] == "2024-01-03 15:30"
    assert result["page_unit_header"] == "元/吨"
    assert result["table_count"] == 2
    assert result["commodity_rows"] == 1


def test_verify_page_rejects_missing_table() -> None:
    result = cbc.verify_page(
        _page_html(include_main_table=False),
        dt.date(2024, 1, 3),
    )

    assert result["status"] == "no_table"
    assert result["error"] == "expected>=2_tables_got_1"
    assert result["commodity_rows"] == 0


def test_verify_page_rejects_wrong_date() -> None:
    result = cbc.verify_page(
        _page_html(header_date="2024年01月03日", title_date="2024年01月03日"),
        dt.date(2024, 1, 4),
    )

    assert result["status"] == "date_mismatch"
    assert result["page_date"] == "2024-01-03"
    assert result["error"] == "expected_2024-01-04_got_2024-01-03"
    assert result["commodity_rows"] == 0


def test_verify_page_honors_explicit_block() -> None:
    result = cbc.verify_page(
        _page_html(body_note="访问过于频繁，请稍后再试"),
        dt.date(2024, 1, 3),
    )

    assert result["status"] == "blocked"
    assert result["error"] == "anti_bot_keyword:访问过于频繁"


def test_verify_page_accepts_explicit_no_data_table() -> None:
    result = cbc.verify_page(
        _page_html(include_rows=False),
        dt.date(2024, 1, 3),
    )

    assert result["status"] == "no_data"
    assert result["commodity_rows"] == 0


def test_verify_cached_file_cache_validity_uses_tmp_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cache_dir = tmp_path / "basis"
    monkeypatch.setattr(cbc, "CACHE_DIR", cache_dir)
    day = dt.date(2024, 1, 3)

    assert cbc.verify_cached_file(day) is None

    html_text = _page_html()
    html_bytes = html_text.encode("utf-8")
    cache_dir.mkdir(parents=True)
    (cache_dir / "20240103.html").write_bytes(html_bytes)
    valid = cbc.verify_cached_file(day)

    assert valid is not None
    assert valid["status"] == "ok"
    assert valid["sha256"] == hashlib.sha256(html_bytes).hexdigest()
    assert valid["bytes"] == len(html_bytes)

    (cache_dir / "20240104.html").write_text(
        _page_html(header_date="2024年01月03日", title_date="2024年01月03日"),
        encoding="utf-8",
    )
    assert cbc.verify_cached_file(dt.date(2024, 1, 4)) is None


def test_main_recovers_valid_tmp_cache_and_records_timestamps(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "project"
    calendar_path = root / "data" / "raw" / "rolling" / "daily" / "rb.parquet"
    calendar_path.parent.mkdir(parents=True)
    pd.DataFrame({"trade_date": [pd.Timestamp("2024-01-03")]}).to_parquet(
        calendar_path,
        index=False,
    )
    cache_dir = root / "data" / "raw" / "rolling" / "cache" / "basis"
    cache_dir.mkdir(parents=True)
    html_bytes = _page_html().encode("utf-8")
    (cache_dir / "20240103.html").write_bytes(html_bytes)
    evidence_dir = root / "data" / "raw" / "rolling" / "basis_fetch"

    monkeypatch.setattr(cbc, "PROJECT_ROOT", root)
    monkeypatch.setattr(cbc, "CALENDAR_PATH", calendar_path)
    monkeypatch.setattr(cbc, "CACHE_DIR", cache_dir)
    monkeypatch.setattr(cbc, "EVIDENCE_DIR", evidence_dir)
    monkeypatch.setattr(cbc, "REJECTED_DIR", evidence_dir / "rejected")
    monkeypatch.setattr(cbc, "MANIFEST_PATH", evidence_dir / "manifest.jsonl")
    monkeypatch.setattr(cbc, "SUMMARY_PATH", evidence_dir / "summary.json")
    monkeypatch.setattr(cbc, "CHROME_FAILURE_PATH", evidence_dir / "chrome_launch_failure.json")

    assert cbc.main([]) == 0

    manifest = [
        json.loads(line)
        for line in cbc.MANIFEST_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(manifest) == 1
    record = manifest[0]
    assert record["trade_date"] == "2024-01-03"
    assert record["status"] == "ok"
    assert record["page_date"] == "2024-01-03"
    assert record["page_publish_time"] == "2024-01-03 15:30"
    assert record["sha256"] == hashlib.sha256(html_bytes).hexdigest()
    assert record["fetched_at_utc"].endswith("+00:00")
    assert record["recovered_from_cache"] is True
    assert record["transport"] == "cache_recovered"

    summary = json.loads(cbc.SUMMARY_PATH.read_text(encoding="utf-8"))
    assert summary["cached_files_ok"] == 1
    assert summary["remaining_dates_count"] == 0
    assert summary["last_run"]["stop_reason"] == "nothing_to_fetch"


def test_cli_only_supports_chrome_and_has_no_http_fallback() -> None:
    assert cbc.parse_args([]).transport == "chrome"
    assert cbc.parse_args(["--transport", "chrome"]).transport == "chrome"
    with pytest.raises(SystemExit):
        cbc.parse_args(["--transport", "http"])
    with pytest.raises(SystemExit):
        cbc.parse_args(["--transport", "auto"])

    source = Path(cbc.__file__).read_text(encoding="utf-8")
    assert not hasattr(cbc, "HttpTransport")
    assert "requests" not in source
    assert "HttpTransport" not in source
    assert "--remote-allow-origins=*" not in source
    assert "taskkill" not in source
    assert "ExitStack" in source


def test_cache_rolling_alt_leaves_basis_to_chrome_script() -> None:
    alt = _load_script("cache_rolling_alt")
    source = Path(alt.__file__).read_text(encoding="utf-8")

    assert "basis" not in alt.SOURCES
    assert {"stock", "shfe_receipts", "ine_receipts", "czce_receipts", "seats"} <= set(alt.SOURCES)
    assert "100ppi.com" not in source
    assert "cache_basis_chrome.py" in (alt.__doc__ or "")
