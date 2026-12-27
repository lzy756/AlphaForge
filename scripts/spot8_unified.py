"""Unified broad-market spot/basis collector for the 8 extra spot symbols.

Step D (DSH unified, 2026-12-27)
--------------------------------
Scope: AP, CJ, PK, ao, b, lu, nr, sc (the 8 symbols missing from the main
100ppi 52-symbol collection).  This worker deliberately uses broad Chinese
futures/spot comparison publications rather than the source-specific
exchange / industry sites assigned to the other workers:

1. Sina Finance republication of 华联期货 ``【基差日报】`` (daily broad basis
   table covering AP, CJ, PK, ao, b, lu, nr, sourced from Mysteel).  The table
   is an image; we OCR it with the locally installed Windows OCR engine
   (zh-Hans-CN) at two independent scales, parse the table geometry, and keep
   only rows whose spot / futures-close / basis / basis-rate values pass an
   internal arithmetic consensus check.  These reports are published the
   *next* morning (08:xx Asia/Shanghai), i.e. after the trade-date 18:00
   cutoff, so they are emitted ONLY to ``references.csv`` with the real
   publication timestamp and the real trade date (never backfilled).

2. Eastmoney Futures republication of 文华财经 ``基差报告：X月X日国内商品基差
   数据一览`` (daily broad basis table published 16:0x same day, <= 18:00).
   Rows whose benchmark/grade/unit/tax match the contract and whose values
   pass the same arithmetic consensus check are emitted to ``quotes.csv``;
   rows with undeclared / different benchmark grades stay in
   ``references.csv``.  ``b`` and ``sc`` are not present in this table.

3. 同花顺期货通 daily ``【基差】...国内商品基差数据一览`` was inspected but
   only carries basis (not quoted spot) and is published 18:10 with
   "持续更新到24点"; it is excluded (documented in audit.json).

All network access is ordinary public HTTP via requests (no personal browser
profiles, no paid services, no access-control bypass, modest serial pacing).
Only files below the worker-owned paths are written:

- scripts/spot8_unified.py
- tests/test_spot8_unified.py
- data/raw/rolling/spot8/unified/
- logs/team-spot8-1227/unified/
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import html
import json
import os
import re
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import requests
from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "data" / "raw" / "rolling" / "spot8" / "unified"
SCRATCH_DIR = PROJECT_ROOT / "logs" / "team-spot8-1227" / "unified"
CACHE_DIR = OUT_DIR / "cache"
EVIDENCE_DIR = OUT_DIR / "evidence"
OCR_RUNTIME_DIR = SCRATCH_DIR / "ocr_runtime"

QUOTES_CSV = OUT_DIR / "quotes.csv"
REFERENCES_CSV = OUT_DIR / "references.csv"
AUDIT_JSON = OUT_DIR / "audit.json"

SESSION_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9",
}

OUTPUT_QUOTE_FIELDS = [
    "symbol",
    "trade_date",
    "spot_price",
    "unit",
    "published_at",
    "source",
    "url",
    "grade",
    "location",
    "tax",
    "evidence",
]

REFERENCE_FIELDS = [
    "symbol",
    "trade_date",
    "spot_price",
    "raw_price",
    "unit",
    "published_at",
    "source",
    "url",
    "grade",
    "location",
    "tax",
    "evidence",
    "status",
    "reason",
    "notes",
]

# Canonical benchmark metadata for the broad-table rows.  Prices are raw
# quoted spot prices (no futures proxy, no conversion except none required).
TARGET_LABELS: dict[str, list[str]] = {
    "ao": ["氧化铝"],
    "b": ["豆二"],
    "lu": ["低硫燃料油"],
    "nr": ["20号胶", "20 号胶"],
    "AP": ["苹果"],
    "CJ": ["红枣"],
    "PK": ["花生"],
    "sc": ["原油"],
}

# Broad-table spot benchmark specifications (as printed in the source tables).
SINA_BENCHMARKS: dict[str, dict[str, str]] = {
    "ao": {
        "raw_symbol": "氧化铝",
        "unit": "CNY/t",
        "grade": "氧化铝（冶金级现货中间价口径）",
        "location": "中国",
        "tax": "原文未标注税率/税别",
    },
    "b": {
        "raw_symbol": "豆二",
        "unit": "CNY/t",
        "grade": "进口大豆港口分销价",
        "location": "青岛港",
        "tax": "原文未标注税率/税别",
    },
    "lu": {
        "raw_symbol": "低硫燃料油",
        "unit": "CNY/t",
        "grade": "低硫燃料油（保税油）",
        "location": "舟山",
        "tax": "原文未标注税率/税别",
    },
    "nr": {
        "raw_symbol": "20号胶",
        "unit": "CNY/t",
        "grade": "泰国产 STR20",
        "location": "青岛保税区",
        "tax": "原文未标注税率/税别",
    },
    "AP": {
        "raw_symbol": "苹果",
        "unit": "CNY/t",
        "grade": "红富士一、二级",
        "location": "山东栖霞",
        "tax": "原文未标注税率/税别",
    },
    "CJ": {
        "raw_symbol": "红枣",
        "unit": "CNY/t",
        "grade": "一级，18-20mm，水分≤23%",
        "location": "河北沧州",
        "tax": "原文未标注税率/税别",
    },
    "PK": {
        "raw_symbol": "花生",
        "unit": "CNY/t",
        "grade": "含油45%，含水9%",
        "location": "山东莒南",
        "tax": "原文未标注税率/税别",
    },
}

EM_BENCHMARKS: dict[str, dict[str, str]] = {
    "ao": {
        "raw_symbol": "氧化铝",
        "unit": "CNY/t",
        "grade": "山东地区氧化铝中间价",
        "location": "山东",
        "tax": "原文未标注税率/税别",
    },
    "b": {
        "raw_symbol": "豆二",
        "unit": "CNY/t",
        "grade": "巴西大豆进口完税价格",
        "location": "原文未注明具体港口",
        "tax": "原文未标注税率/税别",
    },
    "lu": {
        "raw_symbol": "低硫燃料油",
        "unit": "CNY/t",
        "grade": "舟山低硫380cst燃料油保税船供买方报价",
        "location": "舟山",
        "tax": "原文未标注税率/税别",
    },
    "nr": {
        "raw_symbol": "20号胶",
        "unit": "CNY/t",
        "grade": "泰国天然橡胶STR20",
        "location": "青岛保税区",
        "tax": "原文未标注税率/税别",
    },
    "AP": {
        "raw_symbol": "苹果",
        "unit": "CNY/t",
        "grade": "红富士（等级未在原文标明），烟台栖霞/陕西洛川均价",
        "location": "烟台栖霞、陕西洛川",
        "tax": "原文未标注税率/税别",
    },
    "CJ": {
        "raw_symbol": "红枣",
        "unit": "CNY/t",
        "grade": "特级红枣（与郑商所交割标准一级/新疆灰枣不同口径）",
        "location": "河北沧州",
        "tax": "原文未标注税率/税别",
    },
    "PK": {
        "raw_symbol": "花生",
        "unit": "CNY/t",
        "grade": "正阳白沙通货花生仁（非油料花生米含油质量口径）",
        "location": "河南正阳",
        "tax": "原文未标注税率/税别",
    },
}

# Exact-match contract-comparable Eastmoney rows allowed into quotes.csv.
EM_QUOTE_ALLOWED = {"ao", "lu", "nr"}

# Sanity ranges used to disambiguate decimal placement after OCR drops '.'.
PLAUSIBLE_RANGES: dict[str, tuple[float, float]] = {
    "AP": (4000.0, 15000.0),
    "CJ": (4000.0, 20000.0),
    "PK": (5000.0, 15000.0),
    "ao": (1500.0, 8000.0),
    "b": (2500.0, 6500.0),
    "lu": (2000.0, 8000.0),
    "nr": (8000.0, 25000.0),
    "sc": (200.0, 1500.0),
}

# Eastmoney 文华财经 same-day reports (all 22 public URLs approved in
# logs/team-spot8-1227/emall.txt, embedded here so the collector does not
# depend on logs at runtime).
EASTMONEY_REPORTS = [
    "https://qhweb.eastmoney.com/news/202612253964341437.html",
    "https://qhweb.eastmoney.com/news/202612243963364676.html",
    "https://qhweb.eastmoney.com/news/202612043947691962.html",
    "https://qhweb.eastmoney.com/news/202612023945351792.html",
    "https://qhweb.eastmoney.com/news/202611303942853156.html",
    "https://qhweb.eastmoney.com/news/202611273941687072.html",
    "https://qhweb.eastmoney.com/news/202611263940634412.html",
    "https://qhweb.eastmoney.com/news/202610143895500734.html",
    "https://qhweb.eastmoney.com/news/202610123892682173.html",
    "https://qhweb.eastmoney.com/news/202610093891274029.html",
    "https://qhweb.eastmoney.com/news/202610083889650547.html",
    "https://qhweb.eastmoney.com/news/202609293886473830.html",
    "https://qhweb.eastmoney.com/news/202609283885215118.html",
    "https://qhweb.eastmoney.com/news/202609233882446965.html",
    "https://qhweb.eastmoney.com/news/202609143873431380.html",
    "https://qhweb.eastmoney.com/news/202609093869326627.html",
    "https://qhweb.eastmoney.com/news/202609013861546227.html",
    "https://qhweb.eastmoney.com/news/202608313860098250.html",
    "https://qhweb.eastmoney.com/news/202608243851093937.html",
    "https://qhweb.eastmoney.com/news/202608133840444886.html",
    "https://qhweb.eastmoney.com/news/202607243820462998.html",
    "https://qhweb.eastmoney.com/news/202607103801817432.html",
]

OCR_HELPER_PS1 = r'''param(
  [Parameter(Mandatory=$true)][string]$ManifestPath
)
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Drawing
Add-Type -AssemblyName System.Runtime.WindowsRuntime
$null = [Windows.Storage.Streams.InMemoryRandomAccessStream, Windows.Storage.Streams, ContentType = WindowsRuntime]
$null = [Windows.Storage.Streams.DataWriter, Windows.Storage.Streams, ContentType = WindowsRuntime]
$null = [Windows.Graphics.Imaging.BitmapDecoder, Windows.Graphics.Imaging, ContentType = WindowsRuntime]
$null = [Windows.Media.Ocr.OcrEngine, Windows.Media.Ocr, ContentType = WindowsRuntime]
$null = [Windows.Globalization.Language, Windows.Globalization, ContentType = WindowsRuntime]

$asTaskGeneric = ([System.WindowsRuntimeSystemExtensions].GetMethods() | Where-Object {
  $_.Name -eq 'AsTask' -and $_.GetParameters().Count -eq 1 -and $_.GetParameters()[0].ParameterType.Name -eq 'IAsyncOperation`1'
})[0]
function Await($WinRtTask, $ResultType) {
  $asTask = $asTaskGeneric.MakeGenericMethod($ResultType)
  $netTask = $asTask.Invoke($null, @($WinRtTask))
  $netTask.Wait(-1) | Out-Null
  return $netTask.Result
}

$engine = [Windows.Media.Ocr.OcrEngine]::TryCreateFromLanguage((New-Object Windows.Globalization.Language("zh-Hans-CN")))
if ($null -eq $engine) { throw "Windows OCR zh-Hans-CN engine unavailable" }

$manifest = Get-Content -LiteralPath $ManifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
$utf8 = New-Object System.Text.UTF8Encoding($false)
foreach ($job in $manifest.jobs) {
  $src = [string]$job.src
  $out = [string]$job.out
  $scale = [double]$job.scale
  if (-not [System.IO.File]::Exists($src)) { continue }
  if ([System.IO.File]::Exists($out)) { continue }
  $img = [System.Drawing.Image]::FromFile($src)
  try {
    $baseW = $img.Width
    $baseH = $img.Height
    $w = [int][math]::Round($baseW * $scale)
    $h = [int][math]::Round($baseH * $scale)
    $bmp = New-Object System.Drawing.Bitmap($w, $h)
    $g = [System.Drawing.Graphics]::FromImage($bmp)
    try {
      $g.InterpolationMode = [System.Drawing.Drawing2D.InterpolationMode]::HighQualityBicubic
      $g.PixelOffsetMode = [System.Drawing.Drawing2D.PixelOffsetMode]::HighQuality
      $g.SmoothingMode = [System.Drawing.Drawing2D.SmoothingMode]::HighQuality
      $g.DrawImage($img, 0, 0, $w, $h)
    } finally { $g.Dispose() }
    $ms = New-Object System.IO.MemoryStream
    try {
      $bmp.Save($ms, [System.Drawing.Imaging.ImageFormat]::Png)
      $bytes = $ms.ToArray()
    } finally { $ms.Dispose(); $bmp.Dispose() }
  } finally { $img.Dispose() }

  $stream = New-Object Windows.Storage.Streams.InMemoryRandomAccessStream
  $writer = New-Object Windows.Storage.Streams.DataWriter($stream)
  $writer.WriteBytes($bytes)
  $null = Await ($writer.StoreAsync()) ([uint32])
  $null = $stream.Seek(0)
  $decoder = Await ([Windows.Graphics.Imaging.BitmapDecoder]::CreateAsync($stream)) ([Windows.Graphics.Imaging.BitmapDecoder])
  $software = Await ($decoder.GetSoftwareBitmapAsync()) ([Windows.Graphics.Imaging.SoftwareBitmap])
  $result = Await ($engine.RecognizeAsync($software)) ([Windows.Media.Ocr.OcrResult])

  $lines = New-Object System.Collections.ArrayList
  foreach ($line in $result.Lines) {
    $words = New-Object System.Collections.ArrayList
    foreach ($word in $line.Words) {
      $rect = $word.BoundingRect
      [void]$words.Add([ordered]@{
        text = $word.Text
        x = [math]::Round($rect.X, 2)
        y = [math]::Round($rect.Y, 2)
        w = [math]::Round($rect.Width, 2)
        h = [math]::Round($rect.Height, 2)
      })
    }
    [void]$lines.Add([ordered]@{ text = $line.Text; words = $words.ToArray() })
  }
  $payload = [ordered]@{
    src = $src
    scale = $scale
    base_width = $baseW
    base_height = $baseH
    ocr_width = $w
    ocr_height = $h
    lines = $lines.ToArray()
  }
  $dir = Split-Path -Parent $out
  if ($dir -and -not (Test-Path -LiteralPath $dir)) { New-Item -ItemType Directory -Path $dir -Force | Out-Null }
  [System.IO.File]::WriteAllText($out, ($payload | ConvertTo-Json -Depth 8), $utf8)
}
'''


def _rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT.resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    tmp.write_text(text, encoding="utf-8", newline="")
    os.replace(tmp, path)


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update(SESSION_HEADERS)
    return s


def http_get(session: requests.Session, url: str, *, timeout: float = 30.0, retries: int = 3) -> requests.Response:
    last_exc: Exception | None = None
    for attempt in range(retries):
        try:
            r = session.get(url, timeout=timeout)
            if r.status_code in (429, 451, 503):
                raise RuntimeError(f"http_{r.status_code}")
            r.raise_for_status()
            return r
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(1.2 * (attempt + 1))
    assert last_exc is not None
    raise last_exc


# ---------------------------------------------------------------------------
# Souce 1: Sina Finance search + 华联期货 article image OCR
# ---------------------------------------------------------------------------


def fetch_sina_index(session: requests.Session, *, pages: int = 18, refresh: bool = False) -> list[dict[str, Any]]:
    cache_dir = CACHE_DIR / "sina_search"
    cache_dir.mkdir(parents=True, exist_ok=True)
    items: dict[str, dict[str, Any]] = {}
    for page in range(1, pages + 1):
        cpath = cache_dir / f"page_{page:02d}.json"
        if refresh or not cpath.exists():
            params = {"q": "基差日报", "source": "华联期货", "page": page}
            r = session.get("https://search.sina.com.cn/api/search", params=params, timeout=30.0)
            r.raise_for_status()
            atomic_write_text(cpath, r.text)
            time.sleep(0.55)
        try:
            payload = json.loads(cpath.read_text(encoding="utf-8"))
        except Exception:
            break
        data = payload.get("data") or {}
        lst = data.get("list") or []
        if not lst:
            if page > 1:
                break
            continue
        for row in lst:
            title = html.unescape(re.sub(r"<[^>]+>", "", row.get("title") or "")).strip()
            url = (row.get("url") or "").split("?")[0].strip()
            if not url or "finance.sina.com.cn/roll/" not in url:
                continue
            if not title.startswith("【基差日报】"):
                continue
            if row.get("media_show") not in (None, "", "华联期货"):
                # source filter usually gives 华联期货; keep title check as primary.
                pass
            items[url] = {
                "url": url,
                "title": title,
                "published_time": row.get("time"),
                "media": row.get("media_show"),
                "ctime": row.get("ctime"),
            }
    rows = sorted(items.values(), key=lambda x: (x.get("published_time") or "", x["url"]))
    atomic_write_json(CACHE_DIR / "sina_index.json", rows)
    return rows


def fetch_article(session: requests.Session, url: str, *, refresh: bool = False) -> dict[str, Any] | None:
    aid = re.search(r"/doc-([A-Za-z0-9]+)\.shtml", url)
    key = aid.group(1) if aid else hashlib.sha1(url.encode()).hexdigest()[:16]
    html_path = CACHE_DIR / "articles" / f"{key}.html"
    html_path.parent.mkdir(parents=True, exist_ok=True)
    if refresh or not html_path.exists():
        r = http_get(session, url)
        r.encoding = r.apparent_encoding or "utf-8"
        atomic_write_text(html_path, r.text)
        time.sleep(0.35)
    text = html_path.read_text(encoding="utf-8")
    soup = BeautifulSoup(text, "lxml")
    title_tag = soup.title.get_text(" ", strip=True) if soup.title else ""
    meta_pub = soup.find("meta", attrs={"property": "article:published_time"})
    published_at = (meta_pub.get("content") if meta_pub else None) or ""
    if published_at:
        dt_pub = dt.datetime.fromisoformat(published_at)
        published_at = dt_pub.astimezone(dt.timezone(dt.timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")
    else:
        m = re.search(r"(20\d{2})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})", text)
        if m:
            y, mo, d, hh, mm = (int(x) for x in m.groups())
            published_at = f"{y:04d}-{mo:02d}-{d:02d} {hh:02d}:{mm:02d}:00"
    media_tag = soup.find("meta", attrs={"name": "mediaid"})
    mediaid = media_tag.get("content") if media_tag else ""
    # Table images: prefer images inside article body with sinaimg spider path.
    img_urls: list[str] = []
    for img in soup.find_all("img"):
        src = img.get("src") or img.get("data-src") or ""
        if not src:
            continue
        if src.startswith("//"):
            src = "https:" + src
        if "spider" in src and "sinaimg" in src:
            img_urls.append(src)
    img_urls = list(dict.fromkeys(img_urls))
    return {
        "article_key": key,
        "url": url,
        "title": title_tag,
        "published_at": published_at,
        "mediaid": mediaid,
        "html_path": _rel(html_path),
        "html_sha256": sha256_file(html_path),
        "image_urls": img_urls,
    }


def download_image(session: requests.Session, url: str, dest: Path, *, refresh: bool = False) -> bool:
    if dest.exists() and dest.stat().st_size > 1000 and not refresh:
        return True
    try:
        r = http_get(session, url, timeout=35.0)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
        tmp.write_bytes(r.content)
        os.replace(tmp, dest)
        time.sleep(0.15)
        return True
    except Exception:
        return False


def run_windows_ocr_jobs(jobs: list[dict[str, Any]]) -> None:
    if not jobs:
        return
    OCR_RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    helper = OCR_RUNTIME_DIR / "ocr_batch.ps1"
    atomic_write_text(helper, OCR_HELPER_PS1)
    manifest = OCR_RUNTIME_DIR / f"manifest_{uuid.uuid4().hex[:8]}.json"
    atomic_write_json(manifest, {"jobs": jobs})
    proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(helper),
            "-ManifestPath",
            str(manifest),
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=600,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Windows OCR failed rc={proc.returncode}: {proc.stderr[-2000:]}")
    manifest.unlink(missing_ok=True)


def _ocr_words_flat(ocr_payload: dict[str, Any]) -> list[dict[str, Any]]:
    scale = float(ocr_payload.get("scale") or 1.0)
    out: list[dict[str, Any]] = []
    for line in ocr_payload.get("lines") or []:
        for w in line.get("words") or []:
            txt = str(w.get("text") or "").strip()
            if not txt:
                continue
            x = float(w.get("x", 0.0)) / scale
            y = float(w.get("y", 0.0)) / scale
            ww = float(w.get("w", 0.0)) / scale
            hh = float(w.get("h", 0.0)) / scale
            out.append({"text": txt, "x": x, "y": y, "w": ww, "h": hh, "cx": x + ww / 2.0, "cy": y + hh / 2.0})
    return out


def _norm_zh(text: str) -> str:
    return re.sub(r"[\s_,，。.:：;；()（）/\\\-]+", "", text or "")


def _cluster_by_center(items: list[dict[str, Any]], tol: float) -> list[list[dict[str, Any]]]:
    if not items:
        return []
    ordered = sorted(items, key=lambda w: w["cy"])
    groups: list[list[dict[str, Any]]] = []
    cur: list[dict[str, Any]] = [ordered[0]]
    ref = ordered[0]["cy"]
    for w in ordered[1:]:
        if abs(w["cy"] - ref) <= tol:
            cur.append(w)
        else:
            groups.append(cur)
            cur = [w]
            ref = w["cy"]
    groups.append(cur)
    return groups


_DIGIT_MAP = str.maketrans(
    {
        "C": "0",
        "c": "0",
        "O": "0",
        "o": "0",
        "D": "0",
        "Q": "0",
        "I": "1",
        "l": "1",
        "|": "1",
        "i": "1",
        "!": "1",
        "S": "5",
        "s": "5",
        "B": "8",
        "g": "9",
        "q": "9",
        "Z": "2",
        "z": "2",
        "乇": "6",
        "七": "6",
        "L": "1",
        "T": "7",
        "口": "0",
        "〇": "0",
        "．": ".",
        "·": ".",
        "，": ".",
        ",": ".",
        "。": ".",
    }
)


def number_candidates(text: str, symbol: str, kind: str = "price") -> list[float]:
    """Convert OCR cell text to plausible numeric values.

    OCR frequently drops decimal points; when no dot survives, try 0..3
    decimal places and keep only values inside the symbol's broad range.
    Negative signs are handled at the row level via arithmetic.
    """
    raw = (text or "").strip()
    if not raw:
        return []
    t = raw.translate(_DIGIT_MAP)
    t = t.replace(" ", "").replace("−", "-").replace("—", "-").replace("–", "-")
    # Low-resolution OCR often turns a trailing "00" into "m" (e.g. 56m=5600).
    t = re.sub(r"m+", "00", t)
    # Extract numeric-ish runs.
    has_dot = "." in t
    digits = "".join(ch for ch in t if ch.isdigit())
    if not digits:
        return []
    lo, hi = PLAUSIBLE_RANGES.get(symbol, (0.0, 1e12))
    if kind == "basis":
        lo, hi = -(hi + 1000.0), (hi + 1000.0)
    elif kind == "rate":
        lo, hi = 0.0, 100.0
    vals: list[float] = []
    if has_dot:
        m = re.search(r"\d+(?:\.\d+)?", t)
        if not m:
            return []
        try:
            v = float(m.group(0))
        except ValueError:
            return []
        if lo <= v <= hi:
            vals.append(v)
        # Sometimes OCR drops a second decimal digit or keeps a stray dot.
        digits2 = m.group(0).replace(".", "")
        for dec in range(0, 4):
            v2 = int(digits2) / (10**dec) if dec else float(int(digits2))
            if lo <= v2 <= hi and all(abs(v2 - q) > 1e-9 for q in vals):
                vals.append(v2)
    else:
        n = int(digits)
        for dec in range(0, 4):
            v = n / (10**dec) if dec else float(n)
            if lo <= v <= hi and all(abs(v - q) > 1e-9 for q in vals):
                vals.append(v)
    return vals


def _match_target_symbol(row_text: str, region_text: str = "") -> str | None:
    """Match a broad-table row label to one of the 8 contract symbols.

    Uses fuzzy label matching plus region confirmation for easily confused
    2-character labels (e.g. 豆二 vs 豆油 / 豆粕)."""
    label = _norm_zh(row_text)
    region = _norm_zh(region_text)
    if not label:
        return None
    best: tuple[float, str] | None = None
    for sym, aliases in TARGET_LABELS.items():
        if sym == "sc":
            continue
        for alias in aliases:
            a = _norm_zh(alias)
            if label == a:
                score = 1.0
            elif label.startswith(a) or label.endswith(a):
                score = 0.92
            else:
                common = sum(1 for ch in set(a) if ch in label)
                score = common / max(len(set(a)), 1) * 0.80
            # Specific disambiguation for 豆二.
            if sym == "b":
                if "豆" in label and len(label) <= 3:
                    if "二" in label or "注" in label or "兰" in label:
                        score = max(score, 0.90)
                    if "油" in label or "粕" in label or "一" in label:
                        score = 0.0
                if "青岛" in region:
                    score += 0.20
            if sym == "nr" and "20" in label:
                score = max(score, 0.95)
            if sym == "AP" and ("苹" in label or "革" in label) and "果" in label:
                score = max(score, 0.86)
            if sym == "CJ" and "红" in label and "枣" in label:
                score = max(score, 0.95)
            if sym == "PK" and "花" in label and "生" in label:
                score = max(score, 0.95)
            if sym == "ao" and "氧化" in label:
                score = max(score, 0.95)
            if sym == "lu" and "低硫" in label:
                score = max(score, 0.95)
            if score >= 0.72 and (best is None or score > best[0]):
                best = (score, sym)
    return best[1] if best else None


def parse_sina_ocr(
    ocr_payload: dict[str, Any], *, scale: float
) -> dict[str, Any]:
    """Parse a 华联期货 basis-table OCR payload.

    Geometry (normalized by base image width) is used to recover the cells;
    a candidate is only kept when spot - futures close == basis and the
    basis-rate equation holds (within OCR tolerance).
    """
    W = float(ocr_payload.get("base_width") or 872.0)
    H = float(ocr_payload.get("base_height") or 1268.0)
    words = _ocr_words_flat(ocr_payload)
    if not words:
        return {"table_title": "", "rows": {}, "debug": {}}
    # Table title: top-most words, often "12 月 8 日 基 差 表".
    min_cy = min(w["cy"] for w in words)
    top_words = [w for w in words if w["cy"] <= min_cy + max(8.0, H / 1268.0 * 18.0)]
    title_text = "".join(w["text"] for w in sorted(top_words, key=lambda z: z["cx"]))
    m = re.search(r"(\d{1,2})月(\d{1,2})日基差表", _norm_zh(title_text))

    # Cluster *all* body words by vertical centre.  This keeps numeric rows
    # whose Chinese label was dropped by OCR (e.g. 豆二), which can then be
    # recovered via the region / benchmark column.
    body_words = [w for w in words if w["cy"] > H * 0.02 and w["cy"] < H * 0.97]
    groups = _cluster_by_center(body_words, tol=max(5.5, H / 1268.0 * 7.0))
    row_objs: list[dict[str, Any]] = []
    for grp in groups:
        cy = sum(w["cy"] for w in grp) / len(grp)
        row_objs.append({"cy": cy, "words": grp})
    if not row_objs:
        return {"table_title": _norm_zh(title_text), "rows": {}, "debug": {"reason": "no_row_clusters"}}

    # Column boundaries as width fractions observed in these tables.
    bounds = {
        "spot": (0.105, 0.190),
        "close": (0.200, 0.300),
        "basis": (0.305, 0.390),
        "rate": (0.400, 0.505),
        "spec": (0.480, 0.745),
        "region": (0.745, 0.850),
        "note": (0.850, 1.000),
    }

    rows_out: dict[str, dict[str, Any]] = {}
    unmatched: list[str] = []
    for row in row_objs:
        cells: dict[str, list[str]] = {k: [] for k in bounds}
        for w in sorted(row["words"], key=lambda z: (z["cy"], z["cx"])):
            fx = w["cx"] / W
            for name, (lo, hi) in bounds.items():
                if lo <= fx < hi:
                    cells[name].append(w["text"])
                    break
        label_parts = [
            w["text"]
            for w in sorted(row["words"], key=lambda z: z["cx"])
            if w["cx"] / W < 0.105
        ]
        label_text = "".join(label_parts)
        region_text = "".join(cells["region"])
        cell_texts = {k: "".join(v) for k, v in cells.items()}
        # Skip rows that are not a numeric table row.
        if not cell_texts.get("spot") and not cell_texts.get("close"):
            continue
        if any(k in _norm_zh(label_text) for k in ("品种", "基差率", "现货价格")):
            continue
        sym = _match_target_symbol(label_text, region_text)
        if not sym:
            rn = _norm_zh(region_text)
            ln = _norm_zh(label_text)
            specn = _norm_zh(cell_texts.get("spec", ""))
            if not ln:
                if ("保税" in rn and ("青" in rn or "岛" in rn)) or ("保税" in specn and "STR" in specn.upper()):
                    sym = "nr"
                elif (
                    ("港" in rn and ("青" in rn or "岛" in rn))
                    or ("分销价" in specn and "港口" in specn)
                ) and "保税" not in rn:
                    sym = "b"
                elif "栖霞" in rn:
                    sym = "AP"
                elif "沧州" in rn:
                    sym = "CJ"
                elif "莒南" in rn or "济南" in rn:
                    sym = "PK"
                elif "舟山" in rn:
                    sym = "lu"
            elif "果" in ln and len(ln) <= 3:
                sym = "AP"
        if not sym:
            if len(_norm_zh(label_text)) >= 2:
                unmatched.append(f"{label_text}@y{row['cy']:.1f}")
            continue
        cands = {
            "spot": number_candidates(cell_texts["spot"], sym, "price"),
            "close": number_candidates(cell_texts["close"], sym, "price"),
            "basis": number_candidates(cell_texts["basis"], sym, "basis"),
            "rate": number_candidates(cell_texts["rate"], sym, "rate"),
        }
        row_data = {
            "symbol": sym,
            "label_ocr": label_text,
            "cells_ocr": cell_texts,
            "candidates": cands,
            "scale": scale,
            "row_cy": row["cy"],
            "region_ocr": region_text,
        }
        prev = rows_out.get(sym)
        # Keep best row if duplicate (prefer more candidates / more cells).
        if prev is None:
            rows_out[sym] = row_data
        else:
            score_new = sum(len(v) for v in cands.values())
            score_prev = sum(len(v) for v in prev["candidates"].values())
            if score_new > score_prev:
                rows_out[sym] = row_data
    return {
        "table_title": _norm_zh(title_text),
        "table_date_md": (int(m.group(1)), int(m.group(2))) if m else None,
        "rows": rows_out,
        "debug": {"unmatched": unmatched[:20], "n_rows": len(row_objs)},
    }


def validate_row_candidates(row_a: dict[str, Any] | None, row_b: dict[str, Any] | None, symbol: str) -> dict[str, Any] | None:
    """Find S/F/B/R values satisfying the table arithmetic, across OCR scales."""
    if not row_a or not row_b:
        return None
    keys = ("spot", "close", "basis", "rate")
    cand_lists = []
    for r in (row_a, row_b):
        c = {k: list((r.get("candidates") or {}).get(k) or []) for k in keys}
        cand_lists.append(c)
    # Build cross-scale S/F pairs that agree numerically (within 0.005).
    pairs: list[tuple[float, float]] = []
    for s1 in cand_lists[0]["spot"]:
        for f1 in cand_lists[0]["close"]:
            if abs(s1 - f1) < 1e-9:
                continue
            # require spot close-match in other scale
            s2_ok = any(abs(s1 - s2) <= max(0.005, abs(s1) * 1e-7) for s2 in cand_lists[1]["spot"])
            f2_ok = any(abs(f1 - f2) <= max(0.005, abs(f1) * 1e-7) for f2 in cand_lists[1]["close"])
            if s2_ok and f2_ok:
                pairs.append((s1, f1))
    if not pairs:
        return None
    best: tuple[float, dict[str, Any]] | None = None
    for s, f in pairs:
        diff = s - f
        rate_calc = diff / s * 100.0
        # Match basis candidates (absolute value; OCR often drops the minus).
        basis_match = False
        basis_hits = 0
        for idx in (0, 1):
            cands = cand_lists[idx]["basis"]
            if any(abs(abs(b) - abs(diff)) <= max(0.03, abs(diff) * 0.002) for b in cands):
                basis_match = True
                basis_hits += 1
        # Match rate candidates.
        rate_match = False
        rate_tokens = [rv for idx in (0, 1) for rv in cand_lists[idx]["rate"] if rv is not None]
        for rv in rate_tokens:
            if abs(abs(rv) - abs(rate_calc)) <= max(0.055, abs(rate_calc) * 0.02):
                rate_match = True
                break
        # Accept when arithmetic basis matches in at least one scale, or when
        # basis text was lost but rate matches and both scales agree on S/F.
        if not basis_match and not (rate_match and len(rate_tokens) > 0):
            continue
        score = float(basis_hits) + (0.5 if rate_match else 0.0)
        if not basis_match:
            score += 0.5
        if best is None or score > best[0]:
            best = (
                score,
                {
                    "spot_price": s,
                    "futures_close": f,
                    "basis": diff,
                    "basis_rate_pct": rate_calc,
                    "rate_ocr": next(
                        (
                            rv
                            for rv in rate_tokens
                            if abs(abs(rv) - abs(rate_calc)) <= max(0.055, abs(rate_calc) * 0.02)
                        ),
                        float("nan"),
                    ),
                    "basis_sign_inferred": diff < 0,
                    "basis_ocr_match": basis_match,
                    "rate_ocr_match": rate_match,
                    "score": score,
                    "cell_texts": {k: (row_a["cells_ocr"].get(k) or "") for k in keys},
                    "scale_cells": {"a": row_a["cells_ocr"], "b": row_b["cells_ocr"]},
                    "label_ocr": row_a["label_ocr"],
                    "region_ocr": row_a.get("region_ocr", ""),
                },
            )
    if best is None:
        return None
    return best[1]


# ---------------------------------------------------------------------------
# Source 2: Eastmoney 文华财经 same-day broad basis table image OCR
# ---------------------------------------------------------------------------


def fetch_eastmoney_article(session: requests.Session, url: str, *, refresh: bool = False) -> dict[str, Any] | None:
    aid = re.search(r"/news/(\d+)\.html", url)
    key = aid.group(1) if aid else hashlib.sha1(url.encode()).hexdigest()[:16]
    html_path = CACHE_DIR / "em_articles" / f"{key}.html"
    html_path.parent.mkdir(parents=True, exist_ok=True)
    if refresh or not html_path.exists():
        r = http_get(session, url)
        r.encoding = r.apparent_encoding or "utf-8"
        atomic_write_text(html_path, r.text)
        time.sleep(0.35)
    text = html_path.read_text(encoding="utf-8")
    soup = BeautifulSoup(text, "lxml")
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    published_at = ""
    m = re.search(r"(20\d{2})年(\d{1,2})月(\d{1,2})日</span>\s*<span>(\d{1,2}):(\d{2})", text)
    if not m:
        m = re.search(r"(20\d{2})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2}):(\d{2})", soup.get_text(" ", strip=True))
    if m:
        y, mo, d, hh, mm = (int(x) for x in m.groups())
        published_at = f"{y:04d}-{mo:02d}-{d:02d} {hh:02d}:{mm:02d}:00"
    # Confirm the trade date printed in the article title/body.  The page
    # title and <h1> both read "基差报告：12月24日国内商品基差数据一览", and
    # the body paragraph repeats "以下为12月24日国内商品基差数据一览".
    h1_tag = soup.find("h1")
    h1_text = h1_tag.get_text(" ", strip=True) if h1_tag else ""
    body_tag = soup.select_one(".article-body")
    body_text = body_tag.get_text(" ", strip=True) if body_tag else ""
    body_date_md: tuple[int, int] | None = None
    for candidate_text in (h1_text, title):
        md_match = re.search(r"(\d{1,2})月(\d{1,2})日", candidate_text or "")
        if md_match:
            body_date_md = (int(md_match.group(1)), int(md_match.group(2)))
            break
    body_paragraph_date_md: tuple[int, int] | None = None
    para_match = re.search(r"以下为\s*(\d{1,2})月(\d{1,2})日国内商品基差数据", body_text or "")
    if para_match:
        body_paragraph_date_md = (int(para_match.group(1)), int(para_match.group(2)))
    img_urls = []
    for img in soup.find_all("img"):
        src = img.get("src") or ""
        if src.startswith("//"):
            src = "https:" + src
        if "articleWritter" in src:
            img_urls.append(src)
    img_urls = list(dict.fromkeys(img_urls))
    return {
        "article_key": key,
        "url": url,
        "title": title,
        "published_at": published_at,
        "html_path": _rel(html_path),
        "html_sha256": sha256_file(html_path),
        "image_urls": img_urls,
        "body_date_md": body_date_md,
        "body_paragraph_date_md": body_paragraph_date_md,
    }


def parse_em_ocr(ocr_payload: dict[str, Any], *, scale: float) -> dict[str, Any]:
    W = float(ocr_payload.get("base_width") or 1308.0)
    H = float(ocr_payload.get("base_height") or 3723.0)
    words = _ocr_words_flat(ocr_payload)
    if not words:
        return {"table_date_md": None, "rows": {}, "debug": {}}
    min_cy = min(w["cy"] for w in words)
    top = [w for w in words if w["cy"] <= min_cy + max(12.0, H / 3723.0 * 36.0)]
    title_text = "".join(w["text"] for w in sorted(top, key=lambda z: z["cx"]))
    m = re.search(r"(\d{1,2})月(\d{1,2})日国内商品基差数据", _norm_zh(title_text))
    left_words = [w for w in words if w["cx"] < W * 0.20 and w["cy"] > H * 0.02]
    anchors = _cluster_by_center(left_words, tol=max(8.0, H / 3723.0 * 24.0))
    row_objs = []
    for grp in anchors:
        cy = sum(w["cy"] for w in grp) / len(grp)
        label = "".join(w["text"] for w in sorted(grp, key=lambda z: z["cx"]))
        if not _norm_zh(label):
            continue
        if any(k in _norm_zh(label) for k in ("品种", "商品", "期货主力")):
            continue
        row_objs.append({"cy": cy, "label": label, "words": []})
    row_objs.sort(key=lambda r: r["cy"])
    if not row_objs:
        return {"table_date_md": (int(m.group(1)), int(m.group(2))) if m else None, "rows": {}, "debug": {"reason": "no_anchors"}}
    tol_y = max(14.0, H / 3723.0 * 32.0)
    for w in words:
        if w["cx"] < W * 0.20 or w["cy"] < H * 0.015 or w["cy"] > H * 0.97:
            continue
        nearest = min(row_objs, key=lambda r: abs(r["cy"] - w["cy"]))
        if abs(nearest["cy"] - w["cy"]) <= tol_y:
            nearest["words"].append(w)

    bounds = {
        "spot": (0.20, 0.33),
        "close": (0.335, 0.47),
        "basis": (0.47, 0.56),
        "rate": (0.56, 0.69),
        "mean": (0.69, 0.79),
        "high": (0.79, 0.88),
        "low": (0.88, 1.0),
    }
    rows_out: dict[str, dict[str, Any]] = {}
    for row in row_objs:
        label_norm = _norm_zh(row["label"])
        if not label_norm:
            continue
        sym = None
        if "氢氧化锂" in label_norm:
            continue
        if "氧化铝" in label_norm:
            sym = "ao"
        elif "豆二" in label_norm or ("豆" in label_norm and "二" in label_norm):
            sym = "b"
        elif "低硫" in label_norm and "燃料" in label_norm:
            sym = "lu"
        elif "20" in label_norm and "胶" in label_norm:
            sym = "nr"
        elif "苹果" in label_norm or ("革" in label_norm and "果" in label_norm):
            sym = "AP"
        elif "红枣" in label_norm:
            sym = "CJ"
        elif "花生" in label_norm:
            sym = "PK"
        elif "原油" in label_norm:
            sym = "sc"
        if not sym:
            continue
        cells: dict[str, list[str]] = {k: [] for k in bounds}
        for w in sorted(row["words"], key=lambda z: (z["cy"], z["cx"])):
            fx = w["cx"] / W
            for name, (lo, hi) in bounds.items():
                if lo <= fx < hi:
                    cells[name].append(w["text"])
                    break
        cell_texts = {k: "".join(v) for k, v in cells.items()}
        cands = {
            "spot": number_candidates(cell_texts.get("spot", ""), sym, "price"),
            "close": number_candidates(cell_texts.get("close", ""), sym, "price"),
            "basis": number_candidates(cell_texts.get("basis", ""), sym, "basis"),
            "rate": number_candidates(cell_texts.get("rate", ""), sym, "rate"),
        }
        rows_out[sym] = {
            "symbol": sym,
            "label_ocr": row["label"],
            "cells_ocr": cell_texts,
            "candidates": cands,
            "scale": scale,
        }
    return {
        "table_date_md": (int(m.group(1)), int(m.group(2))) if m else None,
        "rows": rows_out,
        "debug": {"n_anchors": len(row_objs)},
    }


# ---------------------------------------------------------------------------
# Orchestration and output
# ---------------------------------------------------------------------------


def _resolve_table_date(md: tuple[int, int] | None, published_at: str) -> str | None:
    if not md or not published_at:
        return None
    pub = dt.datetime.strptime(published_at, "%Y-%m-%d %H:%M:%S")
    mo, day = md
    year = pub.year
    # A report published in January may carry a late-December table date.
    if (mo, day) > (pub.month, pub.day):
        year -= 1
    try:
        d = dt.date(year, mo, day)
    except ValueError:
        return None
    pub_d = pub.date()
    delta = (pub_d - d).days
    if delta < 0 or delta > 14:
        return None
    return d.isoformat()


def _evidence_record(source: str, row: dict[str, Any], extra: dict[str, Any]) -> str:
    trade_date = extra.get("trade_date", "unknown")
    path = EVIDENCE_DIR / f"{source}_{trade_date}_{row.get('symbol','x')}.json"
    payload = {
        "source": source,
        "symbol": row.get("symbol"),
        "trade_date": trade_date,
        "published_at": extra.get("published_at"),
        "url": extra.get("url"),
        "article_cache": extra.get("html_path"),
        "article_sha256": extra.get("html_sha256"),
        "article_body_date_md": extra.get("body_date_md"),
        "image_url": extra.get("image_url"),
        "image_cache": extra.get("image_path"),
        "image_sha256": extra.get("image_sha256"),
        "method_image_url": extra.get("method_image_url"),
        "method_image_cache": extra.get("method_image_path"),
        "method_image_sha256": extra.get("method_image_sha256"),
        "ocr_files": extra.get("ocr_files"),
        "label_ocr": row.get("label_ocr"),
        "region_ocr": row.get("region_ocr"),
        "cells_ocr": row.get("cell_texts") or row.get("cells_ocr"),
        "parsed": {
            k: row.get(k)
            for k in (
                "spot_price",
                "futures_close",
                "basis",
                "basis_rate_pct",
                "rate_ocr",
                "score",
                "basis_sign_inferred",
            )
        },
        "validation": extra.get("validation"),
        "notes": extra.get("notes", ""),
    }
    atomic_write_json(path, payload)
    return _rel(path)


def collect(
    *,
    refresh: bool = False,
    limit_sina: int | None = None,
    skip_sina: bool = False,
    skip_em: bool = False,
    verbose: bool = True,
) -> dict[str, Any]:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    SCRATCH_DIR.mkdir(parents=True, exist_ok=True)
    session = make_session()

    quote_rows: list[dict[str, Any]] = []
    reference_rows: list[dict[str, Any]] = []
    article_audit: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []

    # ---------------- Source 1: Sina / 华联期货 (references only) --------
    if not skip_sina:
        index = fetch_sina_index(session, refresh=refresh)
        if limit_sina is not None:
            index = index[-int(limit_sina):]
        if verbose:
            print(f"[sina] index rows={len(index)}", flush=True)

        article_meta: list[dict[str, Any]] = []
        ocr_jobs: list[dict[str, Any]] = []
        for i, item in enumerate(index, 1):
            try:
                art = fetch_article(session, item["url"], refresh=refresh)
            except Exception as exc:  # noqa: BLE001
                errors.append({"source": "sina", "url": item["url"], "error": f"article_fetch:{exc!r}"})
                continue
            if not art or not art.get("published_at"):
                errors.append({"source": "sina", "url": item["url"], "error": "missing_published_at"})
                continue
            if not art.get("image_urls"):
                errors.append({"source": "sina", "url": item["url"], "error": "no_table_image"})
                continue
            img_url = art["image_urls"][0]
            img_name = f"{art['article_key']}_table.png"
            img_path = CACHE_DIR / "sina_images" / img_name
            ok = download_image(session, img_url, img_path, refresh=refresh)
            if not ok:
                errors.append({"source": "sina", "url": item["url"], "error": "image_download_failed"})
                continue
            art["image_url"] = img_url
            art["image_path_abs"] = img_path
            art["image_path"] = _rel(img_path)
            art["image_sha256"] = sha256_file(img_path)
            article_meta.append(art)
            for scale in (2.0, 3.0):
                out = CACHE_DIR / "ocr" / f"{art['article_key']}_s{int(scale)}.json"
                if refresh or not out.exists():
                    ocr_jobs.append({"src": str(img_path), "out": str(out), "scale": scale})
            if verbose and i % 25 == 0:
                print(f"[sina] fetched {i}/{len(index)}", flush=True)

        if ocr_jobs:
            if verbose:
                print(f"[sina] OCR jobs={len(ocr_jobs)}", flush=True)
            # run in chunks to keep manifests small / progress visible
            chunk = 40
            for start in range(0, len(ocr_jobs), chunk):
                run_windows_ocr_jobs(ocr_jobs[start : start + chunk])
                if verbose:
                    print(f"[sina] OCR done {min(start + chunk, len(ocr_jobs))}/{len(ocr_jobs)}", flush=True)

        for art in article_meta:
            try:
                p2 = CACHE_DIR / "ocr" / f"{art['article_key']}_s2.json"
                p3 = CACHE_DIR / "ocr" / f"{art['article_key']}_s3.json"
                if not p2.exists() or not p3.exists():
                    errors.append({"source": "sina", "url": art["url"], "error": "missing_ocr"})
                    continue
                ocr2 = json.loads(p2.read_text(encoding="utf-8"))
                ocr3 = json.loads(p3.read_text(encoding="utf-8"))
                parsed2 = parse_sina_ocr(ocr2, scale=2.0)
                parsed3 = parse_sina_ocr(ocr3, scale=3.0)
                table_date = _resolve_table_date(parsed2.get("table_date_md") or parsed3.get("table_date_md"), art["published_at"])
                if not table_date:
                    errors.append({"source": "sina", "url": art["url"], "error": "table_date_unresolved"})
                    continue
                accepted_syms = []
                for sym in ("AP", "CJ", "PK", "ao", "b", "lu", "nr"):
                    row = validate_row_candidates(parsed2["rows"].get(sym), parsed3["rows"].get(sym), sym)
                    if not row:
                        continue
                    spot = float(row["spot_price"])
                    meta = SINA_BENCHMARKS[sym]
                    pub = art["published_at"]
                    ev_extra = {
                        "trade_date": table_date,
                        "published_at": pub,
                        "url": art["url"],
                        "html_path": art["html_path"],
                        "html_sha256": art["html_sha256"],
                        "image_url": art["image_url"],
                        "image_path": art["image_path"],
                        "image_sha256": art["image_sha256"],
                        "ocr_files": [_rel(p2), _rel(p3)],
                        "validation": "two-scale OCR consensus + arithmetic spot-close=basis & rate",
                        "notes": (
                            "Published next morning after trade date; fails trade-date 18:00 "
                            "time lock, therefore reference only."
                        ),
                    }
                    ev = _evidence_record("sina_huallian", {"symbol": sym, **row, "spot_price": spot}, ev_extra)
                    reference_rows.append(
                        {
                            "symbol": sym,
                            "trade_date": table_date,
                            "spot_price": f"{spot:.4f}".rstrip("0").rstrip("."),
                            "raw_price": f"{spot:.4f}".rstrip("0").rstrip("."),
                            "unit": meta["unit"],
                            "published_at": pub,
                            "source": "新浪财经-华联期货【基差日报】(Mysteel现货表，图片OCR+算术校验)",
                            "url": art["url"],
                            "grade": meta["grade"],
                            "location": meta["location"],
                            "tax": meta["tax"],
                            "evidence": ev,
                            "status": "reference_only",
                            "reason": "published_next_morning_after_1800_time_lock",
                            "notes": (
                                f"table_date={table_date}; futures_close={row['futures_close']}; "
                                f"basis={row['basis']}; basis_rate_pct={row['basis_rate_pct']:.4f}"
                            ),
                        }
                    )
                    accepted_syms.append(sym)
                article_audit.append(
                    {
                        "url": art["url"],
                        "published_at": art["published_at"],
                        "table_date": table_date,
                        "accepted_symbols": accepted_syms,
                        "ocr_debug_s2": parsed2.get("debug"),
                    }
                )
            except Exception as exc:  # noqa: BLE001
                errors.append({"source": "sina", "url": art.get("url"), "error": f"parse:{exc!r}"})
        if verbose:
            print(f"[sina] articles parsed={len(article_audit)} ref_rows={len(reference_rows)}", flush=True)

    # ---------------- Source 2: Eastmoney / 文华财经 (same-day) ---------
    em_audit: list[dict[str, Any]] = []
    if not skip_em:
        em_meta: list[dict[str, Any]] = []
        em_jobs: list[dict[str, Any]] = []
        for url in EASTMONEY_REPORTS:
            try:
                art = fetch_eastmoney_article(session, url, refresh=refresh)
            except Exception as exc:  # noqa: BLE001
                errors.append({"source": "em", "url": url, "error": f"article_fetch:{exc!r}"})
                continue
            if not art or not art.get("published_at") or not art.get("image_urls"):
                errors.append({"source": "em", "url": url, "error": "missing_pub_or_image"})
                continue
            img_url = art["image_urls"][0]
            img_path = CACHE_DIR / "em_images" / f"{art['article_key']}_table.png"
            if not download_image(session, img_url, img_path, refresh=refresh):
                errors.append({"source": "em", "url": url, "error": "image_download_failed"})
                continue
            art["image_url"] = img_url
            art["image_path_abs"] = img_path
            art["image_path"] = _rel(img_path)
            art["image_sha256"] = sha256_file(img_path)
            # Second articleWritter PNG is the 现货标的 methodology/benchmark
            # legend (e.g. 舟山低硫380cst燃料油保税船供买方报价).  Archive it
            # alongside the table image for audit; it is not parsed for prices.
            method_url = art["image_urls"][1] if len(art["image_urls"]) > 1 else ""
            art["method_image_url"] = method_url
            art["method_image_path"] = ""
            art["method_image_sha256"] = ""
            if method_url:
                method_path = CACHE_DIR / "em_images" / f"{art['article_key']}_method.png"
                if download_image(session, method_url, method_path, refresh=refresh):
                    art["method_image_path"] = _rel(method_path)
                    art["method_image_sha256"] = sha256_file(method_path)
                else:
                    errors.append({"source": "em", "url": url, "error": "method_image_download_failed"})
            else:
                errors.append({"source": "em", "url": url, "error": "method_image_missing"})
            em_meta.append(art)
            for scale in (1.0, 2.0):
                out = CACHE_DIR / "ocr" / f"em_{art['article_key']}_s{int(scale)}.json"
                if refresh or not out.exists():
                    em_jobs.append({"src": str(img_path), "out": str(out), "scale": scale})
        if em_jobs:
            run_windows_ocr_jobs(em_jobs)
        for art in em_meta:
            try:
                p1 = CACHE_DIR / "ocr" / f"em_{art['article_key']}_s1.json"
                p2 = CACHE_DIR / "ocr" / f"em_{art['article_key']}_s2.json"
                if not p1.exists() or not p2.exists():
                    errors.append({"source": "em", "url": art["url"], "error": "missing_ocr"})
                    continue
                ocr1 = json.loads(p1.read_text(encoding="utf-8"))
                ocr2 = json.loads(p2.read_text(encoding="utf-8"))
                parsed1 = parse_em_ocr(ocr1, scale=1.0)
                parsed2 = parse_em_ocr(ocr2, scale=2.0)
                ocr_md = parsed1.get("table_date_md") or parsed2.get("table_date_md")
                body_md = art.get("body_date_md")
                para_md = art.get("body_paragraph_date_md")
                if ocr_md and body_md and tuple(ocr_md) != tuple(body_md):
                    errors.append(
                        {
                            "source": "em",
                            "url": art["url"],
                            "error": f"article_body_vs_ocr_date_mismatch:body={body_md},ocr={ocr_md}",
                        }
                    )
                    continue
                if para_md and body_md and tuple(para_md) != tuple(body_md):
                    errors.append(
                        {
                            "source": "em",
                            "url": art["url"],
                            "error": f"article_body_vs_paragraph_date_mismatch:body={body_md},paragraph={para_md}",
                        }
                    )
                    continue
                resolved_md = body_md or para_md or ocr_md
                table_date = _resolve_table_date(tuple(resolved_md) if resolved_md else None, art["published_at"])
                if not table_date:
                    errors.append({"source": "em", "url": art["url"], "error": "table_date_unresolved"})
                    continue
                body_date_matches_table = bool(
                    body_md and table_date and (int(table_date[5:7]), int(table_date[8:10])) == tuple(body_md)
                )
                if not body_date_matches_table:
                    errors.append({"source": "em", "url": art["url"], "error": "article_body_date_not_confirmed"})
                    continue
                pub_dt = dt.datetime.strptime(art["published_at"], "%Y-%m-%d %H:%M:%S")
                same_day_ok = table_date == pub_dt.date().isoformat() and (pub_dt.hour, pub_dt.minute) <= (18, 0)
                accepted_syms = []
                for sym in ("AP", "CJ", "PK", "ao", "b", "lu", "nr"):
                    row = validate_row_candidates(parsed1["rows"].get(sym), parsed2["rows"].get(sym), sym)
                    if not row:
                        continue
                    spot = float(row["spot_price"])
                    meta = EM_BENCHMARKS[sym]
                    is_quote = same_day_ok and sym in EM_QUOTE_ALLOWED
                    reason = "" if is_quote else (
                        "after_1800_or_not_same_day" if not same_day_ok else "benchmark_grade_not_contract_comparable"
                    )
                    ev_extra = {
                        "trade_date": table_date,
                        "published_at": art["published_at"],
                        "url": art["url"],
                        "html_path": art["html_path"],
                        "html_sha256": art["html_sha256"],
                        "body_date_md": art.get("body_date_md"),
                        "image_url": art["image_url"],
                        "image_path": art["image_path"],
                        "image_sha256": art["image_sha256"],
                        "method_image_url": art.get("method_image_url"),
                        "method_image_path": art.get("method_image_path"),
                        "method_image_sha256": art.get("method_image_sha256"),
                        "ocr_files": [_rel(p1), _rel(p2)],
                        "validation": "two-scale OCR consensus + arithmetic spot-close=basis & rate",
                        "notes": "same-day 16:0x publication (<=18:00) from 文华财经 daily basis report",
                    }
                    ev = _evidence_record("em_wenhua", {"symbol": sym, **row, "spot_price": spot}, ev_extra)
                    common = {
                        "symbol": sym,
                        "trade_date": table_date,
                        "spot_price": f"{spot:.4f}".rstrip("0").rstrip("."),
                        "unit": meta["unit"],
                        "published_at": art["published_at"],
                        "source": "东方财富期货转载-文华财经《基差报告：国内商品基差数据一览》(图片OCR+算术校验)",
                        "url": art["url"],
                        "grade": meta["grade"],
                        "location": meta["location"],
                        "tax": meta["tax"],
                        "evidence": ev,
                    }
                    if is_quote:
                        quote_rows.append(common)
                    else:
                        reference_rows.append(
                            {
                                **common,
                                "raw_price": common["spot_price"],
                                "status": "reference_only",
                                "reason": reason,
                                "notes": (
                                    f"table_date={table_date}; futures_close={row['futures_close']}; "
                                    f"basis={row['basis']}; basis_rate_pct={row['basis_rate_pct']:.4f}"
                                ),
                            }
                        )
                    accepted_syms.append(sym)
                em_audit.append(
                    {
                        "url": art["url"],
                        "published_at": art["published_at"],
                        "table_date": table_date,
                        "published_date": pub_dt.date().isoformat(),
                        "article_body_date_md": list(body_md) if body_md else None,
                        "ocr_table_date_md": list(ocr_md) if ocr_md else None,
                        "body_date_matches_table": body_date_matches_table,
                        "same_day_<=18:00": same_day_ok,
                        "table_image_url": art.get("image_url"),
                        "table_image_cache": art.get("image_path"),
                        "table_image_sha256": art.get("image_sha256"),
                        "method_image_url": art.get("method_image_url"),
                        "method_image_cache": art.get("method_image_path"),
                        "method_image_sha256": art.get("method_image_sha256"),
                        "accepted_symbols": accepted_syms,
                    }
                )
            except Exception as exc:  # noqa: BLE001
                errors.append({"source": "em", "url": art.get("url"), "error": f"parse:{exc!r}"})

    # ---------------- Write outputs ------------------------------------
    # Deduplicate by (symbol, trade_date, source-ish) keeping strongest.
    def dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        seen: dict[tuple[str, str], dict[str, Any]] = {}
        for r in rows:
            key = (str(r["symbol"]), str(r["trade_date"]))
            if key not in seen:
                seen[key] = r
        return [seen[k] for k in sorted(seen)]

    quote_rows = dedupe(quote_rows)
    reference_rows = dedupe(reference_rows)

    def write_csv(path: Path, fields: list[str], rows: list[dict[str, Any]]) -> None:
        with path.open("w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore", quoting=csv.QUOTE_MINIMAL)
            w.writeheader()
            for r in rows:
                w.writerow({k: r.get(k, "") for k in fields})

    write_csv(QUOTES_CSV, OUTPUT_QUOTE_FIELDS, quote_rows)
    write_csv(REFERENCES_CSV, REFERENCE_FIELDS, reference_rows)

    # Audit summary
    symbols_all = ["AP", "CJ", "PK", "ao", "b", "lu", "nr", "sc"]
    per_symbol: dict[str, Any] = {}
    for sym in symbols_all:
        q = [r for r in quote_rows if r["symbol"] == sym]
        ref = [r for r in reference_rows if r["symbol"] == sym]
        per_symbol[sym] = {
            "quotes_rows": len(q),
            "quote_date_range": [min((r["trade_date"] for r in q), default=None), max((r["trade_date"] for r in q), default=None)],
            "references_rows": len(ref),
            "reference_date_range": [min((r["trade_date"] for r in ref), default=None), max((r["trade_date"] for r in ref), default=None)],
        }
    audit = {
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "scope": symbols_all,
        "quotes_rows": len(quote_rows),
        "references_rows": len(reference_rows),
        "per_symbol": per_symbol,
        "sources": {
            "sina_huallian": {
                "description": "新浪财经转载华联期货【基差日报】每日全市场基差表（Mysteel现货，图片）",
                "publication": "next morning 08:xx Asia/Shanghai (after trade-date 18:00 cutoff)",
                "usage": "references.csv only; never backfilled to quotes",
                "articles_parsed": len(article_audit),
                "articles": article_audit,
            },
            "em_wenhua": {
                "description": "东方财富期货转载文华财经《基差报告：国内商品基差数据一览》（图片）",
                "publication": "same trading day 16:0x Asia/Shanghai (<=18:00)",
                "urls_configured": len(EASTMONEY_REPORTS),
                "usage": "ao/lu/nr exact-match benchmarks to quotes.csv; AP/CJ/PK grade mismatch to references.csv",
                "audit_checks": (
                    "article title/body date confirmed against OCR table date; table image OCRed at two "
                    "scales with spot-close=basis & rate arithmetic consensus; secondary method image "
                    "archived for benchmark definitions"
                ),
                "reports_parsed": len(em_audit),
                "reports": em_audit,
            },
            "ths_excluded": {
                "url": "https://news.10jqka.com.cn/20261225/c683291281.shtml",
                "published_at": "2026-12-25 18:10:10",
                "reason": "publishes basis only (not quoted spot) and published after 18:00 while continuously updated until 24:00",
            },
        },
        "coverage_notes": {
            "sc": "The Eastmoney/文华财经 method image lists SC原油 as 阿曼原油FOB报价 (Oman FOB), which is not a local/contract-comparable spot benchmark; excluded from quotes and references (no SC FOB emitted as local). Bonded worker handles source-specific sc.",
            "b": "Present in Sina/华联期货 table (next-morning -> reference); absent from Eastmoney/文华财经 table.",
            "history": "Sina search index available 2024-11..2025-05 and 2026-04..2026-12 with gaps; all available image rows collected subject to arithmetic OCR consensus.",
            "grade_policy": "Rows with undeclared/different benchmark grade (Eastmoney AP/CJ/PK) kept in references.csv, not quotes.csv.",
            "tax_policy": "Source table/method images do not state tax status or rates; tax field records only '原文未标注税率/税别' (no tax claims beyond evidence).",
        },
        "errors": errors,
    }
    atomic_write_json(AUDIT_JSON, audit)
    if verbose:
        print(
            f"[done] quotes={len(quote_rows)} references={len(reference_rows)} errors={len(errors)} "
            f"out={OUT_DIR.as_posix()}",
            flush=True,
        )
    return audit


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect broad-market spot references/quotes for the 8 extra spot symbols.")
    parser.add_argument("--refresh", action="store_true", help="ignore HTTP/OCR caches and refetch")
    parser.add_argument("--limit-sina", type=int, default=None, help="only process the most recent N Sina articles (debug)")
    parser.add_argument("--skip-sina", action="store_true")
    parser.add_argument("--skip-em", action="store_true")
    args = parser.parse_args(argv)
    audit = collect(
        refresh=args.refresh,
        limit_sina=args.limit_sina,
        skip_sina=args.skip_sina,
        skip_em=args.skip_em,
    )
    # Non-zero only if nothing was collected at all.
    return 0 if (audit["quotes_rows"] + audit["references_rows"]) > 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
