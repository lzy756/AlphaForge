"""Focused tests for Step D (unified broad-market spot collector)."""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import spot8_unified as u  # noqa: E402


def _mk_word(text: str, x_frac: float, cy: float, *, base_w: float = 872.0, base_h: float = 1268.0, scale: float = 1.0):
    w = 10.0
    h = 10.0
    x = x_frac * base_w
    return {
        "text": text,
        "x": (x - w / 2) * scale,
        "y": (cy - h / 2) * scale,
        "w": w * scale,
        "h": h * scale,
    }


def _word(text: str, x_frac: float, cy: float, *, base_w: float = 872.0, base_h: float = 1268.0, scale: float = 1.0):
    w = 12.0
    h = 10.0
    return {
        "text": text,
        "x": (x_frac * base_w - w / 2) * scale,
        "y": (cy - h / 2) * scale,
        "w": w * scale,
        "h": h * scale,
    }


def _wrap(lines):
    return {"lines": [{"text": " ".join(w["text"] for w in words), "words": words} for words in lines]}


def _sina_payload(*, scale: float = 1.0, label: str = "", region: str = "青岛港"):
    # Title row with month/day, one missing-label 豆二 numeric row.
    ws = [
        _word("12", 0.44, 8, scale=scale),
        _word("月", 0.46, 8, scale=scale),
        _word("1", 0.48, 8, scale=scale),
        _word("日", 0.50, 8, scale=scale),
        _word("基", 0.52, 8, scale=scale),
        _word("差", 0.54, 8, scale=scale),
        _word("表", 0.56, 8, scale=scale),
    ]
    if label:
        for ch in label:
            ws.append(_word(ch, 0.03, 300, scale=scale))
    # numeric cells: spot 4530 close 3923 basis 607 rate 13.40%
    for txt, xf in [
        ("4530", 0.16),
        ("3923", 0.27),
        ("607", 0.36),
        ("13.40%", 0.44),
        ("港口分销价", 0.55),
        (region, 0.78),
    ]:
        ws.append(_word(txt, xf, 300, scale=scale))
    return {
        "scale": scale,
        "base_width": 872.0,
        "base_height": 1268.0,
        "lines": [{"text": "", "words": ws}],
    }


def test_number_candidates_handles_dropped_decimals_and_m_artifact():
    assert 5600.0 in u.number_candidates("56m", "CJ")
    assert 2639.0 in u.number_candidates("2639", "ao")
    # basis may be small or negative relative to the spot price range
    assert 11.0 in u.number_candidates("11", "ao", "basis")
    assert 0.42 in u.number_candidates("042％", "ao", "rate")
    assert 9.41 in u.number_candidates("941％", "lu", "rate")


def test_eastmoney_candidates_embedded_and_tax_claims_are_neutral():
    assert len(u.EASTMONEY_REPORTS) == 22
    assert len(set(u.EASTMONEY_REPORTS)) == 22
    assert all(url.startswith("https://qhweb.eastmoney.com/news/") for url in u.EASTMONEY_REPORTS)
    assert all(meta["tax"] == "原文未标注税率/税别" for meta in u.EM_BENCHMARKS.values())
    assert "sc" not in u.EM_QUOTE_ALLOWED


def test_parse_sina_missing_label_uses_region_and_arithmetic_validates():
    p2 = _sina_payload(scale=1.0)
    p3 = _sina_payload(scale=2.0)
    # p3 coordinates are at scale 2 but parser normalises using payload scale.
    q2 = u.parse_sina_ocr(p2, scale=1.0)
    q3 = u.parse_sina_ocr(p3, scale=2.0)
    assert q2["table_date_md"] == (12, 1)
    assert "b" in q2["rows"]
    assert "b" in q3["rows"]
    row = u.validate_row_candidates(q2["rows"]["b"], q3["rows"]["b"], "b")
    assert row is not None
    assert row["spot_price"] == 4530.0
    assert row["futures_close"] == 3923.0
    assert row["basis"] == 607.0
    assert row["basis_ocr_match"] is True


def test_validate_rejects_inconsistent_ocr_row():
    p2 = _sina_payload(scale=1.0)
    q2 = u.parse_sina_ocr(p2, scale=1.0)
    bad_a = json.loads(json.dumps(q2["rows"]["b"]))
    bad_b = json.loads(json.dumps(q2["rows"]["b"]))
    for bad in (bad_a, bad_b):
        bad["candidates"]["basis"] = [999.0]
        bad["candidates"]["rate"] = [42.0]
    assert u.validate_row_candidates(bad_a, bad_b, "b") is None


def test_parse_sina_label_fuzzy_apple_variant():
    p = _sina_payload(scale=1.0, label="节果", region="栖霞")
    q = u.parse_sina_ocr(p, scale=1.0)
    assert "AP" in q["rows"]


def test_resolve_table_date_across_year_and_holiday_gap():
    assert u._resolve_table_date((12, 1), "2026-12-02 08:51:44") == "2026-12-02"[:0] + "2026-12-01"
    assert u._resolve_table_date((12, 31), "2027-01-02 08:51:00") == "2026-12-31"
    assert u._resolve_table_date((12, 4), "2026-12-07 08:51:07") == "2026-12-04"
    assert u._resolve_table_date((12, 1), "2026-12-20 08:51:00") is None


def test_eastmoney_parse_synthetic_ao_row():
    ws = []
    for txt, xf in [
        ("氧化铝", 0.04),
        ("2630", 0.24),
        ("2619", 0.40),
        ("11", 0.50),
        ("0.42%", 0.61),
    ]:
        ws.append({"text": txt, "x": xf * 1308.0 - 10, "y": 100.0 - 5, "w": 20, "h": 10})
    payload = {
        "scale": 1.0,
        "base_width": 1308.0,
        "base_height": 3723.0,
        "lines": [{"text": "", "words": ws}],
    }
    # title row on top for date parse
    payload["lines"][0]["words"] += [
        {"text": "12", "x": 400, "y": 20, "w": 20, "h": 10},
        {"text": "月", "x": 430, "y": 20, "w": 20, "h": 10},
        {"text": "25", "x": 460, "y": 20, "w": 20, "h": 10},
        {"text": "日", "x": 490, "y": 20, "w": 20, "h": 10},
        {"text": "国", "x": 520, "y": 20, "w": 20, "h": 10},
        {"text": "内", "x": 550, "y": 20, "w": 20, "h": 10},
        {"text": "商", "x": 580, "y": 20, "w": 20, "h": 10},
        {"text": "品", "x": 610, "y": 20, "w": 20, "h": 10},
        {"text": "基", "x": 640, "y": 20, "w": 20, "h": 10},
        {"text": "差", "x": 670, "y": 20, "w": 20, "h": 10},
        {"text": "数", "x": 700, "y": 20, "w": 20, "h": 10},
        {"text": "据", "x": 730, "y": 20, "w": 20, "h": 10},
    ]
    parsed = u.parse_em_ocr(payload, scale=1.0)
    assert parsed["table_date_md"] == (12, 25)
    assert "ao" in parsed["rows"]
    row = u.validate_row_candidates(parsed["rows"]["ao"], parsed["rows"]["ao"], "ao")
    assert row is not None
    assert row["spot_price"] == 2630.0
    assert row["futures_close"] == 2619.0
    assert row["basis"] == 11.0


def test_generated_outputs_if_present_have_required_schema():
    qpath = ROOT / "data" / "raw" / "rolling" / "spot8" / "unified" / "quotes.csv"
    rpath = ROOT / "data" / "raw" / "rolling" / "spot8" / "unified" / "references.csv"
    if not qpath.exists() or not rpath.exists():
        pytest.skip("collection outputs not generated yet")
    with qpath.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == u.OUTPUT_QUOTE_FIELDS
        for row in reader:
            assert row["symbol"] in u.TARGET_LABELS
            assert row["unit"] in ("CNY/t", "CNY/bbl")
            assert float(row["spot_price"]) > 0
            assert row["published_at"] and len(row["published_at"]) == 19
            assert (ROOT / row["evidence"]).exists()
    with rpath.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == u.REFERENCE_FIELDS
        for row in reader:
            assert row["symbol"] in u.TARGET_LABELS
            assert float(row["spot_price"]) > 0
            assert row["status"] == "reference_only"
            assert row["reason"]
            assert (ROOT / row["evidence"]).exists()
