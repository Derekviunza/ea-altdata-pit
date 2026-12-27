"""Pluggable fetchers & parsers for CBK Treasury Bills and Kenya PPIP OCDS tenders."""

from __future__ import annotations

import json
import re
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

CBK_TBILLS_URL = "https://centralbank.go.ke/treasury-bills-results/"
PPIP_ACTIVE_TENDERS_URL = "https://tenders.go.ke/api/active-tenders?perpage=50&page=1"
USER_AGENT = "ea-altdata-pit/0.1 (+https://github.com/Derekviunza/ea-altdata-pit)"


def parse_cbk_tbills_html(html: str) -> List[Dict[str, Any]]:
    """
    Parse structured CBK Treasury Bills results HTML table rows into canonical records.
    Designed to tolerate minor markup shifts while validating numeric/tenor bounds downstream.
    """
    records: List[Dict[str, Any]] = []
    row_re = re.compile(r"<tr[^>]*>(.*?)</tr>", re.IGNORECASE | re.DOTALL)
    cell_re = re.compile(r"<t[dh][^>]*>(.*?)</t[dh]>", re.IGNORECASE | re.DOTALL)
    tag_re = re.compile(r"<[^>]+>")

    for rm in row_re.finditer(html):
        cells = [
            re.sub(r"\s+", " ", tag_re.sub(" ", cm.group(1))).strip()
            for cm in cell_re.finditer(rm.group(1))
        ]
        if len(cells) < 3:
            continue
        joined = " | ".join(cells)
        tenor_match = re.search(r"\b(91|182|364)\b", joined)
        date_match = re.search(r"\b(20\d{2}-\d{2}-\d{2}|\d{2}/\d{2}/20\d{2})\b", joined)
        issue_match = re.search(r"\b(\d{3,5}/(?:91|182|364)|\d{4})\b", joined)
        yield_match = re.search(r"\b(\d{1,2}\.\d{2,4})%?", joined)

        if not (tenor_match and date_match):
            continue

        raw_date = date_match.group(1)
        if "/" in raw_date:
            dd, mm, yyyy = raw_date.split("/")
            iso_date = f"{yyyy}-{mm}-{dd}"
        else:
            iso_date = raw_date

        issue_num = issue_match.group(1) if issue_match else f"CBK-{iso_date}-{tenor_match.group(1)}"
        records.append(
            {
                "as_of_date": iso_date,
                "issue_number": issue_num,
                "tenor_days": int(tenor_match.group(1)),
                "weighted_avg_yield_pct": float(yield_match.group(1)) if yield_match else None,
            }
        )
    return records


def parse_ppip_json(payload: Any) -> List[Dict[str, Any]]:
    """Normalize Kenya PPIP `/api/active-tenders` or OCDS JSON payloads into canonical records."""
    items = payload.get("data", []) if isinstance(payload, dict) else (payload if isinstance(payload, list) else [])
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    out: List[Dict[str, Any]] = []

    for item in items:
        if not isinstance(item, dict):
            continue
        pe = item.get("pe") or item.get("procuring_entity") or {}
        pe_name = pe.get("name") if isinstance(pe, dict) else str(pe or "")
        pm = item.get("procurement_method") or {}
        pm_name = pm.get("title") if isinstance(pm, dict) else str(pm or "")
        cat = item.get("procurement_category") or item.get("category") or {}
        cat_name = cat.get("title") if isinstance(cat, dict) else str(cat or "")

        pub_date = str(item.get("published_at") or item.get("created_at") or today)[:10]
        close_date = str(item.get("close_at") or item.get("closing_date") or "")[:10] or None

        est_val = item.get("estimated_value_kes")
        if est_val is None and isinstance(item.get("value"), dict):
            est_val = item["value"].get("amount")

        out.append(
            {
                "as_of_date": pub_date,
                "tender_ref": item.get("tender_ref") or item.get("ocid") or str(item.get("id", "")),
                "title": item.get("title") or item.get("description") or "",
                "procuring_entity": pe_name,
                "procurement_method": pm_name or None,
                "category": cat_name or None,
                "closing_date": close_date,
                "estimated_value_kes": float(est_val) if est_val is not None else None,
            }
        )
    return out


def fetch_demo_datasets() -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Deterministic local fixture records (including 1 bad record per feed to prove quarantine)."""
    cbk = [
        {
            "as_of_date": "2026-12-17",
            "issue_number": "2660/091",
            "tenor_days": 91,
            "offered_kes_mn": 4000.0,
            "bids_received_kes_mn": 6820.5,
            "accepted_kes_mn": 5940.0,
            "weighted_avg_yield_pct": 11.428,
        },
        {
            "as_of_date": "2026-12-17",
            "issue_number": "2634/182",
            "tenor_days": 182,
            "offered_kes_mn": 10000.0,
            "bids_received_kes_mn": 8410.0,
            "accepted_kes_mn": 8250.0,
            "weighted_avg_yield_pct": 11.915,
        },
        {
            "as_of_date": "2026-12-17",
            "issue_number": "2569/364",
            "tenor_days": 364,
            "offered_kes_mn": 10000.0,
            "bids_received_kes_mn": 14120.0,
            "accepted_kes_mn": 11900.0,
            "weighted_avg_yield_pct": 12.642,
        },
        # Intentionally invalid record -> must be quarantined!
        {
            "as_of_date": "2026-12-17",
            "issue_number": "BAD-001",
            "tenor_days": 91,
            "weighted_avg_yield_pct": 99.5,
        },
    ]

    ppip = [
        {
            "as_of_date": "2026-12-20",
            "tender_ref": "KPLC/9A.2/OT/042/26-27",
            "title": "Supply and Commissioning of Distribution Transformers (Lot 2)",
            "procuring_entity": "Kenya Power and Lighting Company PLC",
            "procurement_method": "Open Tender",
            "category": "Goods",
            "closing_date": "2027-01-18",
            "estimated_value_kes": 485000000.0,
        },
        {
            "as_of_date": "2026-12-21",
            "tender_ref": "KEMSA/ONT/019/2026-2027",
            "title": "Cold-Chain Telemetry & Warehouse Analytics Upgrade",
            "procuring_entity": "Kenya Medical Supplies Authority",
            "procurement_method": "Open National Tender",
            "category": "ICT Services",
            "closing_date": "2027-01-24",
            "estimated_value_kes": 128000000.0,
        },
        # Intentionally invalid record -> must be quarantined!
        {
            "as_of_date": "2026-12-21",
            "tender_ref": "BAD-NEG-1",
            "title": "Corrupt Negative Tender",
            "procuring_entity": "Test Agency",
            "estimated_value_kes": -500.0,
        },
    ]
    return cbk, ppip


def fetch_live_cbk_tbills(timeout: int = 25) -> List[Dict[str, Any]]:
    req = urllib.request.Request(CBK_TBILLS_URL, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        html = resp.read().decode("utf-8", errors="replace")
    return parse_cbk_tbills_html(html)


def fetch_live_ppip_tenders(timeout: int = 25) -> List[Dict[str, Any]]:
    req = urllib.request.Request(
        PPIP_ACTIVE_TENDERS_URL,
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return parse_ppip_json(payload)
