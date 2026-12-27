"""Bi-temporal (Point-in-Time) SQLite + Parquet/JSONL storage ledger."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def compute_sha256(payload: Dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class PitLedger:
    """Append-only bi-temporal store preserving historical revisions and quarantine logs."""

    def __init__(self, db_path: str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path))
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS pit_cbk_tbills (
                record_key TEXT NOT NULL,
                revision_num INTEGER NOT NULL,
                as_of_date TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL,
                issue_number TEXT NOT NULL,
                tenor_days INTEGER NOT NULL,
                offered_kes_mn REAL,
                bids_received_kes_mn REAL,
                accepted_kes_mn REAL,
                weighted_avg_yield_pct REAL,
                bid_to_cover REAL,
                source_url TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                PRIMARY KEY (record_key, revision_num)
            );

            CREATE TABLE IF NOT EXISTS pit_ppip_tenders (
                record_key TEXT NOT NULL,
                revision_num INTEGER NOT NULL,
                as_of_date TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL,
                tender_ref TEXT NOT NULL,
                title TEXT NOT NULL,
                procuring_entity TEXT NOT NULL,
                procurement_method TEXT,
                category TEXT,
                closing_date TEXT,
                estimated_value_kes REAL,
                source_url TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                PRIMARY KEY (record_key, revision_num)
            );

            CREATE TABLE IF NOT EXISTS pit_eac_macro (
                record_key TEXT NOT NULL,
                revision_num INTEGER NOT NULL,
                as_of_date TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL,
                country_iso3 TEXT NOT NULL,
                country_name TEXT NOT NULL,
                indicator_code TEXT NOT NULL,
                indicator_name TEXT NOT NULL,
                period_year INTEGER NOT NULL,
                value REAL NOT NULL,
                source_url TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                PRIMARY KEY (record_key, revision_num)
            );

            CREATE TABLE IF NOT EXISTS validation_quarantine (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                observed_at_utc TEXT NOT NULL,
                dataset TEXT NOT NULL,
                reason TEXT NOT NULL,
                raw_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS ingestion_runs (
                run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at_utc TEXT NOT NULL,
                mode TEXT NOT NULL,
                dataset TEXT NOT NULL,
                inserted_new INTEGER NOT NULL,
                inserted_revisions INTEGER NOT NULL,
                unchanged_skipped INTEGER NOT NULL,
                quarantined INTEGER NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT
            );
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def _latest_state(self, table: str, record_key: str) -> Optional[Tuple[int, str]]:
        row = self._conn.execute(
            f"SELECT revision_num, payload_sha256 FROM {table} WHERE record_key = ? ORDER BY revision_num DESC LIMIT 1",
            (record_key,),
        ).fetchone()
        return (int(row[0]), str(row[1])) if row else None

    def upsert_cbk_tbills(
        self, records: List[Dict[str, Any]], source_url: str, mode: str, observed_at: Optional[str] = None
    ) -> Dict[str, int]:
        obs = observed_at or datetime.now(timezone.utc).isoformat()
        counts = {"new": 0, "revisions": 0, "skipped": 0, "quarantined": 0}
        cur = self._conn.cursor()

        for rec in records:
            err = validate_cbk_record(rec)
            if err:
                cur.execute(
                    "INSERT INTO validation_quarantine (observed_at_utc, dataset, reason, raw_json) VALUES (?, ?, ?, ?)",
                    (obs, "cbk_tbills", err, json.dumps(rec, ensure_ascii=False)),
                )
                counts["quarantined"] += 1
                continue

            key = f"{rec['issue_number']}::{rec['tenor_days']}"
            payload_hash = compute_sha256(rec)
            prev = self._latest_state("pit_cbk_tbills", key)
            if prev and prev[1] == payload_hash:
                counts["skipped"] += 1
                continue
            rev = (prev[0] + 1) if prev else 1
            if prev:
                counts["revisions"] += 1
            else:
                counts["new"] += 1

            offered = rec.get("offered_kes_mn")
            bids = rec.get("bids_received_kes_mn")
            btc = round(bids / offered, 4) if (offered and bids and offered > 0) else rec.get("bid_to_cover")

            cur.execute(
                """
                INSERT INTO pit_cbk_tbills (
                    record_key, revision_num, as_of_date, observed_at_utc, issue_number,
                    tenor_days, offered_kes_mn, bids_received_kes_mn, accepted_kes_mn,
                    weighted_avg_yield_pct, bid_to_cover, source_url, payload_sha256
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    rev,
                    rec["as_of_date"],
                    obs,
                    str(rec["issue_number"]),
                    int(rec["tenor_days"]),
                    offered,
                    bids,
                    rec.get("accepted_kes_mn"),
                    rec.get("weighted_avg_yield_pct"),
                    btc,
                    source_url,
                    payload_hash,
                ),
            )

        cur.execute(
            """
            INSERT INTO ingestion_runs (
                started_at_utc, mode, dataset, inserted_new, inserted_revisions,
                unchanged_skipped, quarantined, status, error_message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (obs, mode, "cbk_tbills", counts["new"], counts["revisions"], counts["skipped"], counts["quarantined"], "OK", None),
        )
        self._conn.commit()
        return counts

    def upsert_ppip_tenders(
        self, records: List[Dict[str, Any]], source_url: str, mode: str, observed_at: Optional[str] = None
    ) -> Dict[str, int]:
        obs = observed_at or datetime.now(timezone.utc).isoformat()
        counts = {"new": 0, "revisions": 0, "skipped": 0, "quarantined": 0}
        cur = self._conn.cursor()

        for rec in records:
            err = validate_ppip_record(rec)
            if err:
                cur.execute(
                    "INSERT INTO validation_quarantine (observed_at_utc, dataset, reason, raw_json) VALUES (?, ?, ?, ?)",
                    (obs, "ppip_tenders", err, json.dumps(rec, ensure_ascii=False)),
                )
                counts["quarantined"] += 1
                continue

            key = str(rec["tender_ref"]).strip().upper()
            payload_hash = compute_sha256(rec)
            prev = self._latest_state("pit_ppip_tenders", key)
            if prev and prev[1] == payload_hash:
                counts["skipped"] += 1
                continue
            rev = (prev[0] + 1) if prev else 1
            if prev:
                counts["revisions"] += 1
            else:
                counts["new"] += 1

            cur.execute(
                """
                INSERT INTO pit_ppip_tenders (
                    record_key, revision_num, as_of_date, observed_at_utc, tender_ref,
                    title, procuring_entity, procurement_method, category,
                    closing_date, estimated_value_kes, source_url, payload_sha256
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    rev,
                    rec["as_of_date"],
                    obs,
                    key,
                    str(rec["title"]).strip(),
                    str(rec["procuring_entity"]).strip(),
                    rec.get("procurement_method"),
                    rec.get("category"),
                    rec.get("closing_date"),
                    rec.get("estimated_value_kes"),
                    source_url,
                    payload_hash,
                ),
            )

        cur.execute(
            """
            INSERT INTO ingestion_runs (
                started_at_utc, mode, dataset, inserted_new, inserted_revisions,
                unchanged_skipped, quarantined, status, error_message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (obs, mode, "ppip_tenders", counts["new"], counts["revisions"], counts["skipped"], counts["quarantined"], "OK", None),
        )
        self._conn.commit()
        return counts

    def upsert_eac_macro(
        self, records: List[Dict[str, Any]], source_url: str, mode: str, observed_at: Optional[str] = None
    ) -> Dict[str, int]:
        obs = observed_at or datetime.now(timezone.utc).isoformat()
        counts = {"new": 0, "revisions": 0, "skipped": 0, "quarantined": 0}
        cur = self._conn.cursor()

        for rec in records:
            err = validate_eac_macro_record(rec)
            if err:
                cur.execute(
                    "INSERT INTO validation_quarantine (observed_at_utc, dataset, reason, raw_json) VALUES (?, ?, ?, ?)",
                    (obs, "eac_macro", err, json.dumps(rec, ensure_ascii=False)),
                )
                counts["quarantined"] += 1
                continue

            key = f"{rec['country_iso3']}::{rec['indicator_code']}::{rec['period_year']}"
            payload_hash = compute_sha256(rec)
            prev = self._latest_state("pit_eac_macro", key)
            if prev and prev[1] == payload_hash:
                counts["skipped"] += 1
                continue
            rev = (prev[0] + 1) if prev else 1
            if prev:
                counts["revisions"] += 1
            else:
                counts["new"] += 1

            cur.execute(
                """
                INSERT INTO pit_eac_macro (
                    record_key, revision_num, as_of_date, observed_at_utc,
                    country_iso3, country_name, indicator_code, indicator_name,
                    period_year, value, source_url, payload_sha256
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    rev,
                    rec["as_of_date"],
                    obs,
                    str(rec["country_iso3"]).upper(),
                    str(rec["country_name"]),
                    str(rec["indicator_code"]),
                    str(rec["indicator_name"]),
                    int(rec["period_year"]),
                    float(rec["value"]),
                    source_url,
                    payload_hash,
                ),
            )

        cur.execute(
            """
            INSERT INTO ingestion_runs (
                started_at_utc, mode, dataset, inserted_new, inserted_revisions,
                unchanged_skipped, quarantined, status, error_message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (obs, mode, "eac_macro", counts["new"], counts["revisions"], counts["skipped"], counts["quarantined"], "OK", None),
        )
        self._conn.commit()
        return counts

    def record_run_error(
        self, dataset: str, mode: str, error_message: str, observed_at: Optional[str] = None
    ) -> None:
        obs = observed_at or datetime.now(timezone.utc).isoformat()
        self._conn.execute(
            """
            INSERT INTO ingestion_runs (
                started_at_utc, mode, dataset, inserted_new, inserted_revisions,
                unchanged_skipped, quarantined, status, error_message
            ) VALUES (?, ?, ?, 0, 0, 0, 0, 'ERROR', ?)
            """,
            (obs, mode, dataset, error_message[:500]),
        )
        self._conn.commit()

    def export_snapshots(self, export_dir: str) -> List[str]:
        """Export PIT tables as Parquet (if pyarrow installed) plus JSONL for universal consumption."""
        out_dir = Path(export_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        written: List[str] = []

        for tbl in ("pit_cbk_tbills", "pit_ppip_tenders", "pit_eac_macro"):
            cur = self._conn.execute(f"SELECT * FROM {tbl} ORDER BY as_of_date, record_key, revision_num")
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]

            jsonl_path = out_dir / f"{tbl}.jsonl"
            jsonl_path.write_text(
                "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + ("\n" if rows else ""),
                encoding="utf-8",
            )
            written.append(str(jsonl_path))

            try:
                import pyarrow as pa  # type: ignore
                import pyarrow.parquet as pq  # type: ignore

                if rows:
                    pq_path = out_dir / f"{tbl}.parquet"
                    table = pa.Table.from_pylist(rows)
                    pq.write_table(table, str(pq_path))
                    written.append(str(pq_path))
            except Exception:
                pass

        # Export ingestion run audit log for transparent daily health tracking
        cur = self._conn.execute("SELECT * FROM ingestion_runs ORDER BY run_id")
        run_cols = [d[0] for d in cur.description]
        run_rows = [dict(zip(run_cols, r)) for r in cur.fetchall()]
        runs_path = out_dir / "ingestion_runs.jsonl"
        runs_path.write_text(
            "\n".join(json.dumps(r, ensure_ascii=False) for r in run_rows) + ("\n" if run_rows else ""),
            encoding="utf-8",
        )
        written.append(str(runs_path))

        return written

    def summary(self) -> Dict[str, Any]:
        cbk_rows = self._conn.execute("SELECT COUNT(*), COUNT(DISTINCT record_key) FROM pit_cbk_tbills").fetchone()
        ppip_rows = self._conn.execute("SELECT COUNT(*), COUNT(DISTINCT record_key) FROM pit_ppip_tenders").fetchone()
        eac_rows = self._conn.execute("SELECT COUNT(*), COUNT(DISTINCT record_key) FROM pit_eac_macro").fetchone()
        quarantine = self._conn.execute("SELECT COUNT(*) FROM validation_quarantine").fetchone()[0]
        runs = self._conn.execute("SELECT COUNT(*) FROM ingestion_runs").fetchone()[0]
        return {
            "db_path": str(self.db_path),
            "cbk_tbills": {"total_pit_rows": cbk_rows[0], "unique_issues": cbk_rows[1]},
            "ppip_tenders": {"total_pit_rows": ppip_rows[0], "unique_tenders": ppip_rows[1]},
            "eac_macro": {"total_pit_rows": eac_rows[0], "unique_series_points": eac_rows[1]},
            "quarantined_rows": quarantine,
            "total_ingestion_runs": runs,
        }


def validate_cbk_record(rec: Dict[str, Any]) -> Optional[str]:
    if not rec.get("issue_number") or not rec.get("as_of_date"):
        return "missing_issue_or_date"
    tenor = rec.get("tenor_days")
    if tenor not in (91, 182, 364):
        return f"invalid_tenor_days:{tenor}"
    yld = rec.get("weighted_avg_yield_pct")
    if yld is not None and not (1.0 <= float(yld) <= 35.0):
        return f"yield_out_of_bounds:{yld}"
    for k in ("offered_kes_mn", "bids_received_kes_mn", "accepted_kes_mn"):
        val = rec.get(k)
        if val is not None and float(val) < 0:
            return f"negative_{k}:{val}"
    return None


def validate_ppip_record(rec: Dict[str, Any]) -> Optional[str]:
    if not rec.get("tender_ref") or not rec.get("title") or not rec.get("procuring_entity") or not rec.get("as_of_date"):
        return "missing_required_ppip_fields"
    val = rec.get("estimated_value_kes")
    if val is not None and float(val) < 0:
        return f"negative_estimated_value_kes:{val}"
    return None


def validate_eac_macro_record(rec: Dict[str, Any]) -> Optional[str]:
    if not rec.get("country_iso3") or not rec.get("indicator_code") or not rec.get("period_year") or rec.get("value") is None:
        return "missing_required_eac_macro_fields"
    val = float(rec["value"])
    code = str(rec["indicator_code"])
    if code == "FP.CPI.TOTL.ZG" and not (-25.0 <= val <= 200.0):
        return f"cpi_out_of_bounds:{val}"
    if code == "NY.GDP.MKTP.KD.ZG" and not (-40.0 <= val <= 40.0):
        return f"gdp_growth_out_of_bounds:{val}"
    if code == "PA.NUS.FCRF" and val <= 0:
        return f"non_positive_fx_rate:{val}"
    return None
