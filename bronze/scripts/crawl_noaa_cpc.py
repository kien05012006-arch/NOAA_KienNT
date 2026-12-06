#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NOAA CPC Teleconnections Bronze Crawler
=======================================
Downloads the 4 official NOAA Climate Prediction Center (CPC) teleconnection
datasets into an immutable, date-partitioned Bronze snapshot:

    bronze/data/ingest_date=YYYY-MM-DD/
        - norm.daily.ao.cdas.z1000.19500101_current.csv   (AO daily index)
        - norm.daily.nao.cdas.z500.19500101_current.csv   (NAO daily index)
        - norm.daily.pna.cdas.z500.19500101_current.csv   (PNA daily index)
        - wksst9120.for                                   (Weekly Nino 3.4 SST/SSTA, 1991-2020 base)
        - _manifest.json                                  (Source + saved SHA-256, URLs, row counts)

Retention ranges are derived backwards from the target Gold USDM Tuesday calendar
(default: gold/data/usdm_week_dates.csv -> 130 weeks, 2020-01-07 .. 2022-06-28):
  - Daily (AO, NAO, PNA): [first_week - 6 days, last_week]
                          = 2020-01-01 .. 2022-06-28 (910 rows per series)
  - Weekly (ENSO)       : [first_week + 1 day - 11*7 days, last_week + 1 day]
                          = 2019-10-23 .. 2022-06-29 (141 Wednesdays)
  - Total Bronze records: 3 x 910 + 141 = 2,871 rows.

All saved text files use normalized LF ('\\n') line endings and UTF-8 encoding so
SHA-256 checksums are reproducible across operating systems.

Usage:
    python3 bronze/scripts/crawl_noaa_cpc.py
    python3 bronze/scripts/crawl_noaa_cpc.py --overwrite
    python3 bronze/scripts/crawl_noaa_cpc.py --daily-start 2020-01-01 --daily-end 2022-06-28 \
        --enso-start 2019-10-23 --enso-end 2022-06-29
    python3 bronze/scripts/crawl_noaa_cpc.py --keep-raw-full --overwrite
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

CPC_DAILY_BASE = "https://ftp.cpc.ncep.noaa.gov/cwlinks/"
DAILY_FILES: Dict[str, str] = {
    "ao": "norm.daily.ao.cdas.z1000.19500101_current.csv",
    "nao": "norm.daily.nao.cdas.z500.19500101_current.csv",
    "pna": "norm.daily.pna.cdas.z500.19500101_current.csv",
}
ENSO_URL = "https://www.cpc.ncep.noaa.gov/data/indices/wksst9120.for"
ENSO_OUT = "wksst9120.for"

DEFAULT_FIRST_USDM_WEEK = date(2020, 1, 7)
DEFAULT_LAST_USDM_WEEK = date(2022, 6, 28)


def resolve_repo_root() -> Path:
    script_dir = Path(__file__).resolve().parent
    candidate = script_dir.parent.parent
    return candidate if (candidate / "bronze").exists() else script_dir.parent


def derive_ranges_from_calendar(
    week_dates_csv: Optional[Path] = None,
) -> Tuple[date, date, date, date]:
    """
    Derive minimal exact Bronze retention windows backwards from the target Gold
    USDM Tuesday calendar:
      - Daily AO/NAO/PNA: [first_tue - 6 days, last_tue]
      - Weekly ENSO     : [first_tue + 1 day - 77 days, last_tue + 1 day]
    """
    first_week = DEFAULT_FIRST_USDM_WEEK
    last_week = DEFAULT_LAST_USDM_WEEK

    if week_dates_csv is not None and week_dates_csv.exists():
        weeks: List[date] = []
        with week_dates_csv.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                raw_val = (row.get("week_date") or "").strip()
                if raw_val:
                    weeks.append(date.fromisoformat(raw_val))
        if not weeks:
            raise ValueError(f"Empty week_date calendar: {week_dates_csv}")
        weeks.sort()
        first_week, last_week = weeks[0], weeks[-1]

    daily_start = first_week - timedelta(days=6)
    daily_end = last_week
    enso_start = first_week + timedelta(days=1) - timedelta(days=11 * 7)
    enso_end = last_week + timedelta(days=1)
    return daily_start, daily_end, enso_start, enso_end


def fetch(url: str, timeout: int = 60) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def filter_daily(raw: bytes, start: date, end: date) -> Tuple[str, int]:
    """Keep CSV header and raw daily lines within [start, end], normalized to LF."""
    lines = raw.decode("utf-8").splitlines()
    keep = [lines[0].rstrip("\r")]
    for line in lines[1:]:
        clean = line.rstrip("\r")
        if not clean.strip():
            continue
        y, m, d = (int(x) for x in clean.split(",")[:3])
        if start <= date(y, m, d) <= end:
            keep.append(clean)
    return "\n".join(keep) + "\n", len(keep) - 1


def filter_enso(raw: bytes, start: date, end: date) -> Tuple[str, int]:
    """
    Slice fixed-width .for lines to Week (0:12) + Nino3.4 SST/SSTA (36:49) within [start, end],
    normalized to LF.
    Supports slicing either the full 9-column NOAA file or an already-sliced 3-column Nino3.4 file.
    """
    lines = [ln.rstrip("\r") for ln in raw.decode("utf-8").splitlines()]
    assert len(lines) >= 5 and lines[3].lstrip().startswith("Week"), (
        "Row 4 is not the expected 'Week' header in wksst9120.for"
    )
    header_blob = " ".join(lines[:4])
    is_full_raw = "Nino1+2" in header_blob or "Nino4" in header_blob

    header = [
        lines[0],
        lines[1],
        " " * 12 + "   Nino34",
        " Week".ljust(12) + "      SST SSTA",
    ]
    kept: List[str] = []
    for line in lines[4:]:
        if not line.strip():
            continue
        week = datetime.strptime(line[:12].strip(), "%d%b%Y").date()
        if start <= week <= end:
            kept.append((line[:12] + line[36:49]) if is_full_raw else line)
    return "\n".join(header + kept) + "\n", len(kept)


def update_manifest_csv(csv_path: Path, records: List[Dict[str, object]]) -> None:
    """Write or update ingestion rows in bronze/data/manifest_download.csv (LF line endings)."""
    fieldnames = [
        "ingest_date",
        "category",
        "filename",
        "url",
        "status",
        "source_size_bytes",
        "saved_size_bytes",
        "rows_kept",
        "kept_range",
        "saved_sha256",
        "error",
    ]
    existing_rows: List[Dict[str, str]] = []
    if csv_path.exists():
        with csv_path.open("r", encoding="utf-8", newline="") as f:
            existing_rows = list(csv.DictReader(f))

    ingest_dates_new = {str(r["ingest_date"]) for r in records}
    kept_existing = [r for r in existing_rows if r.get("ingest_date") not in ingest_dates_new]

    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        for row in kept_existing:
            writer.writerow(row)
        for rec in records:
            writer.writerow(rec)


def parse_args() -> argparse.Namespace:
    repo_root = resolve_repo_root()
    parser = argparse.ArgumentParser(
        description=(
            "Crawl NOAA/CPC teleconnection indices (AO, NAO, PNA, ENSO Nino3.4) into Bronze "
            "using per-group retention windows derived backwards from the USDM Gold calendar."
        )
    )
    parser.add_argument(
        "--bronze-root",
        type=Path,
        default=repo_root / "bronze" / "data",
        help="Destination Bronze data directory (default: <repo_root>/bronze/data).",
    )
    parser.add_argument(
        "--week-dates-csv",
        type=Path,
        default=repo_root / "gold" / "data" / "usdm_week_dates.csv",
        help="Target USDM Tuesday calendar used to derive minimal daily & ENSO windows.",
    )
    parser.add_argument(
        "--ingest-date",
        type=str,
        default=date.today().isoformat(),
        help="Partition ingest date in YYYY-MM-DD format (default: today).",
    )
    parser.add_argument(
        "--daily-start",
        type=str,
        default=None,
        help="Override start date for AO/NAO/PNA (default: first USDM week - 6 days = 2020-01-01).",
    )
    parser.add_argument(
        "--daily-end",
        type=str,
        default=None,
        help="Override end date for AO/NAO/PNA (default: last USDM week = 2022-06-28).",
    )
    parser.add_argument(
        "--enso-start",
        type=str,
        default=None,
        help="Override start date for ENSO (default: first USDM week + 1d - 77d = 2019-10-23).",
    )
    parser.add_argument(
        "--enso-end",
        type=str,
        default=None,
        help="Override end date for ENSO (default: last USDM week + 1d = 2022-06-29).",
    )
    parser.add_argument(
        "--keep-raw-full",
        action="store_true",
        help="Save complete untouched NOAA upstream files without date/column slicing.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite existing snapshot if ingest_date partition already exists.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    default_d_start, default_d_end, default_e_start, default_e_end = derive_ranges_from_calendar(
        args.week_dates_csv
    )
    daily_start = date.fromisoformat(args.daily_start) if args.daily_start else default_d_start
    daily_end = date.fromisoformat(args.daily_end) if args.daily_end else default_d_end
    enso_start = date.fromisoformat(args.enso_start) if args.enso_start else default_e_start
    enso_end = date.fromisoformat(args.enso_end) if args.enso_end else default_e_end

    folder = args.bronze_root / f"ingest_date={args.ingest_date}"
    if (folder / "_manifest.json").exists() and not args.overwrite:
        print(
            f"[SKIP] {folder} already contains _manifest.json. "
            "Use --overwrite to re-crawl this partition."
        )
        return

    folder.mkdir(parents=True, exist_ok=True)

    daily_fields = "year, month, day, giá trị chỉ số (CDAS chuẩn hóa, không đơn vị)"
    enso_fields = (
        "week, nino34_sst, nino34_ssta (Nino 3.4, °C; mốc khí hậu 1991-2020 áp dụng cho SSTA); "
        "định dạng .for, cột cố định [12, 9, 4]"
        if not args.keep_raw_full
        else "raw full wksst9120.for (Nino1+2, Nino3, Nino34, Nino4, °C; mốc khí hậu 1991-2020)"
    )

    jobs = [
        (idx, CPC_DAILY_BASE + fname, fname, "daily", daily_start, daily_end, daily_fields)
        for idx, fname in DAILY_FILES.items()
    ]
    jobs.append(("enso", ENSO_URL, ENSO_OUT, "enso", enso_start, enso_end, enso_fields))

    manifest: List[Dict[str, object]] = []
    csv_records: List[Dict[str, object]] = []

    for category, url, out_name, kind, r_start, r_end, fields in jobs:
        print(f"Downloading {url} ...")
        raw = fetch(url)
        if args.keep_raw_full:
            saved_bytes = raw
            rows = max(
                0,
                len(raw.decode("utf-8", errors="replace").splitlines())
                - (1 if kind == "daily" else 4),
            )
            kept_range = "full_history"
            line_ending = "upstream_raw"
        else:
            if kind == "daily":
                text, rows = filter_daily(raw, r_start, r_end)
            else:
                text, rows = filter_enso(raw, r_start, r_end)
            saved_bytes = text.encode("utf-8")
            kept_range = f"{r_start} .. {r_end}"
            line_ending = "LF"

        out_path = folder / out_name
        out_path.write_bytes(saved_bytes)
        saved_sha = hashlib.sha256(saved_bytes).hexdigest()

        manifest.append(
            {
                "file": out_name,
                "source_url": url,
                "ingest_date": args.ingest_date,
                "source_sha256": hashlib.sha256(raw).hexdigest(),
                "source_size_bytes": len(raw),
                "saved_sha256": saved_sha,
                "saved_size_bytes": len(saved_bytes),
                "line_ending": line_ending,
                "kept_range": kept_range,
                "rows_kept": rows,
                "kept_fields": fields,
            }
        )
        csv_records.append(
            {
                "ingest_date": args.ingest_date,
                "category": category,
                "filename": out_name,
                "url": url,
                "status": "DOWNLOADED",
                "source_size_bytes": len(raw),
                "saved_size_bytes": len(saved_bytes),
                "rows_kept": rows,
                "kept_range": kept_range,
                "saved_sha256": saved_sha,
                "error": "",
            }
        )

    manifest_bytes = (json.dumps(manifest, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    (folder / "_manifest.json").write_bytes(manifest_bytes)
    update_manifest_csv(args.bronze_root / "manifest_download.csv", csv_records)

    total_rows = sum(int(m["rows_kept"]) for m in manifest)
    print(f"Done: {folder} ({len(manifest)} files, total {total_rows:,} rows kept).")


if __name__ == "__main__":
    main()
