"""CLI for ea-altdata-pit."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, List, Optional

from .ledger import PitLedger
from .sources import (
    CBK_TBILLS_URL,
    PPIP_ACTIVE_TENDERS_URL,
    fetch_demo_datasets,
    fetch_live_cbk_tbills,
    fetch_live_ppip_tenders,
)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="ea-altdata", description="East Africa Point-in-Time Alternative-Data Pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ing = sub.add_parser("ingest", help="Ingest CBK T-Bills & Kenya PPIP tenders into bi-temporal PIT ledger.")
    p_ing.add_argument("--mode", choices=["demo", "live"], default="demo")
    p_ing.add_argument("--db", default="data/pit_ledger.db")
    p_ing.add_argument("--export-dir", default="data/exports")
    p_ing.add_argument("--allow-partial", action="store_true", help="Do not fail run if one live portal is temporarily unreachable.")

    p_sum = sub.add_parser("summary", help="Print PIT ledger statistics.")
    p_sum.add_argument("--db", default="data/pit_ledger.db")

    args = parser.parse_args(argv)
    ledger = PitLedger(args.db)

    try:
        if args.cmd == "summary":
            print(json.dumps(ledger.summary(), indent=2))
            return 0

        if args.cmd == "ingest":
            result: Dict[str, Any] = {"mode": args.mode, "feeds": {}, "errors": []}

            if args.mode == "demo":
                cbk_recs, ppip_recs = fetch_demo_datasets()
                result["feeds"]["cbk_tbills"] = ledger.upsert_cbk_tbills(cbk_recs, "demo://cbk_tbills", "demo")
                result["feeds"]["ppip_tenders"] = ledger.upsert_ppip_tenders(ppip_recs, "demo://ppip_tenders", "demo")
            else:
                try:
                    cbk_recs = fetch_live_cbk_tbills()
                    result["feeds"]["cbk_tbills"] = ledger.upsert_cbk_tbills(cbk_recs, CBK_TBILLS_URL, "live")
                except Exception as exc:
                    result["errors"].append(f"cbk_tbills: {exc}")

                try:
                    ppip_recs = fetch_live_ppip_tenders()
                    result["feeds"]["ppip_tenders"] = ledger.upsert_ppip_tenders(ppip_recs, PPIP_ACTIVE_TENDERS_URL, "live")
                except Exception as exc:
                    result["errors"].append(f"ppip_tenders: {exc}")

            result["exported_files"] = ledger.export_snapshots(args.export_dir)
            result["ledger_summary"] = ledger.summary()
            print(json.dumps(result, indent=2))

            if result["errors"] and not args.allow_partial:
                return 1
            return 0
    finally:
        ledger.close()

    return 1


if __name__ == "__main__":
    sys.exit(main())
