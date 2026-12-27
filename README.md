# ea-altdata-pit

**Autonomous Point-in-Time (Bi-Temporal) East African Alternative-Data Pipeline.**

Structured, historical, survivorship-bias-free data from under-digitized emerging markets is one of the few moats that compounds every day it runs. `ea-altdata-pit` captures, validates, and snapshots two high-signal Kenyan public datasets into a bi-temporal ledger (`as_of_date` + `observed_at_utc` + `payload_sha256` + `revision_num`):

1. **Central Bank of Kenya (CBK) Treasury Bill Auction Results** (`https://centralbank.go.ke/treasury-bills-results/`) — weekly 91-day, 182-day, and 364-day issue numbers, auction dates, bid-to-cover ratios, and weighted average yields.
2. **Kenya Public Procurement Information Portal (PPIP / OCDS)** (`https://tenders.go.ke/api/active-tenders` & OCDS `ocds-5whusi`) — procuring entity, tender reference, category, procurement method, published/closing dates, and contract/award value signals.

---

## Institutional Point-in-Time Guarantees

- **Zero Lookahead Bias:** Every ingested record is tagged with immutable `observed_at_utc`, `source_url`, and `payload_sha256`. Revisions append a new `revision_num` rather than overwriting historical observations.
- **Deterministic Data Contracts:** Rejects malformed records (e.g., impossible yields outside `[1.0%, 35.0%]`, negative amounts, missing entity/issue keys) into a structured `validation_quarantine` table with explicit failure codes.
- **Autonomous Free Cloud Schedule:** Includes [`.github/workflows/daily_ingest.yml`](.github/workflows/daily_ingest.yml) to run daily at `06:15 UTC` (`09:15 EAT`) on GitHub Actions, building a multi-year Parquet + SQLite archive automatically.

---

## Quickstart

```bash
# 1. Run end-to-end deterministic offline demo ingestion + Parquet/JSONL export
PYTHONPATH=src python -m ea_altdata ingest --mode demo --db data/pit_ledger.db --export-dir data/exports

# 2. Run live public ingestion against CBK + Kenya PPIP (requires internet access)
PYTHONPATH=src python -m ea_altdata ingest --mode live --db data/pit_ledger.db --export-dir data/exports

# 3. Query Point-in-Time snapshot summary
PYTHONPATH=src python -m ea_altdata summary --db data/pit_ledger.db

# 4. Run full automated test suite
PYTHONPATH=src python -m unittest discover -s tests -v
```
