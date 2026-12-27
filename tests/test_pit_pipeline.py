"""Unit tests for bi-temporal PIT versioning, quarantine validation, and parsers."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from ea_altdata.ledger import PitLedger
from ea_altdata.sources import (
    fetch_demo_datasets,
    fetch_demo_eac_macro,
    parse_cbk_tbills_html,
    parse_ppip_json,
    parse_worldbank_json,
)


class TestEaAltDataPit(unittest.TestCase):
    def test_bitemporal_idempotency_revision_and_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "pit.db"
            export_dir = Path(tmp) / "exports"
            ledger = PitLedger(str(db_path))
            try:
                cbk, ppip = fetch_demo_datasets()

                # First ingestion: 3 valid CBK + 1 quarantined; 2 valid PPIP + 1 quarantined
                c1 = ledger.upsert_cbk_tbills(cbk, "demo://cbk", "demo", observed_at="2026-12-26T06:15:00Z")
                p1 = ledger.upsert_ppip_tenders(ppip, "demo://ppip", "demo", observed_at="2026-12-26T06:15:00Z")
                self.assertEqual((c1["new"], c1["quarantined"]), (3, 1))
                self.assertEqual((p1["new"], p1["quarantined"]), (2, 1))

                # Second identical ingestion: 0 new, 0 revisions, all valid skipped
                c2 = ledger.upsert_cbk_tbills(cbk[:3], "demo://cbk", "demo", observed_at="2026-12-27T06:15:00Z")
                self.assertEqual((c2["new"], c2["revisions"], c2["skipped"]), (0, 0, 3))

                # Third ingestion with a revised CBK yield -> appends revision_num=2 without overwriting rev 1!
                revised = dict(cbk[0])
                revised["weighted_avg_yield_pct"] = 11.499
                c3 = ledger.upsert_cbk_tbills([revised], "demo://cbk", "demo", observed_at="2026-12-28T06:15:00Z")
                self.assertEqual((c3["new"], c3["revisions"]), (0, 1))

                summary = ledger.summary()
                self.assertEqual(summary["cbk_tbills"]["unique_issues"], 3)
                self.assertEqual(summary["cbk_tbills"]["total_pit_rows"], 4)  # 3 original + 1 PIT revision

                exported = ledger.export_snapshots(str(export_dir))
                self.assertTrue(any(p.endswith("pit_cbk_tbills.jsonl") for p in exported))
                self.assertTrue(any(p.endswith("pit_cbk_tbills.parquet") for p in exported))
            finally:
                ledger.close()

    def test_html_and_ppip_parsers(self) -> None:
        html = """
        <table>
          <tr><th>Date</th><th>Issue</th><th>Tenor</th><th>Rate</th></tr>
          <tr><td>2026-12-24</td><td>2661/091</td><td>91</td><td>11.3210%</td></tr>
          <tr><td>24/12/2026</td><td>2570/364</td><td>364</td><td>12.5800%</td></tr>
        </table>
        """
        cbk_rows = parse_cbk_tbills_html(html)
        self.assertEqual(len(cbk_rows), 2)
        self.assertEqual(cbk_rows[0]["tenor_days"], 91)
        self.assertEqual(cbk_rows[1]["as_of_date"], "2026-12-24")

        ppip_payload = {
            "data": [
                {
                    "tender_ref": "MOH/ONT/012/26-27",
                    "title": "Health Data Platform Maintenance",
                    "pe": {"name": "Ministry of Health"},
                    "procurement_method": {"title": "Open Tender"},
                    "procurement_category": {"title": "Services"},
                    "published_at": "2026-12-22T09:00:00Z",
                    "close_at": "2027-01-20T10:00:00Z",
                }
            ]
        }
        ppip_rows = parse_ppip_json(ppip_payload)
        self.assertEqual(len(ppip_rows), 1)
        self.assertEqual(ppip_rows[0]["procuring_entity"], "Ministry of Health")

    def test_eac_macro_parser_bitemporal_and_error_logging(self) -> None:
        wb_payload = [
            {"page": 1, "pages": 1, "total": 1},
            [
                {
                    "indicator": {"id": "FP.CPI.TOTL.ZG", "value": "Inflation, consumer prices (annual %)"},
                    "country": {"id": "KE", "value": "Kenya"},
                    "countryiso3code": "KEN",
                    "date": "2025",
                    "value": 4.52,
                }
            ],
        ]
        parsed = parse_worldbank_json(wb_payload)
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["country_iso3"], "KEN")

        with tempfile.TemporaryDirectory() as tmp:
            ledger = PitLedger(str(Path(tmp) / "pit.db"))
            try:
                demo = fetch_demo_eac_macro()
                res = ledger.upsert_eac_macro(demo, "demo://wb", "demo")
                self.assertEqual((res["new"], res["quarantined"]), (2, 1))
                ledger.record_run_error("ppip_tenders", "live", "SSL cert expired")
                summary = ledger.summary()
                self.assertEqual(summary["eac_macro"]["unique_series_points"], 2)
                self.assertEqual(summary["total_ingestion_runs"], 2)
            finally:
                ledger.close()


if __name__ == "__main__":
    unittest.main()
