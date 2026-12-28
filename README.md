# Sprint 2 · Data Engineer — Mobilité Montréal: the BIXI + weather pipeline

**420-977-VA · AI Development Project · LEA.EU Data Science & AI · Vanier College** · Instructor: Steve Ataky, Ph.D.

Studio Mobilité is building the City of Montréal's mobility data platform. First sources: **BIXI open trip data**
(one file per season since 2014, in **three incompatible formats**) and **hourly weather** from the Open-Meteo
archive API. You build the monthly pipeline — bronze (files + MongoDB) → silver (uniform parquet, validated) →
gold (PostgreSQL marts) — idempotent, gated, drift-aware, scheduled on GCP with and without Docker.

Read `docs/Sprint2_Brief_Mobilite_Montreal.docx` first: problem, requirements per layer, deliverables, rubric.

## Package contents

```
sprint2/
├── README.md · requirements.txt · .env.example · Dockerfile · .dockerignore
├── src/
│   ├── config.py            paths, env, constants (timezone, silver schema)
│   ├── storage.py           MongoDB (Atlas) or JSONL fallback · Neon PostgreSQL or SQLite fallback
│   ├── schema_registry.py   era detection (era_a / era_b / era_c), adapters → uniform schema, SchemaDriftError
│   ├── bronze.py            file manifest (sha256), Open-Meteo fetch, weather_raw, run log
│   ├── silver.py            cleaning rules with counts, pandera gates, parquet partitions, weather tidy-up
│   ├── gold.py              marts (daily_rides, hourly_profile, station_day, weather_daily, ops.*) — delete-insert loads
│   ├── drift.py             schema drift · KPI continuity · PSI/KS distribution drift → ops.drift_report
│   ├── run_pipeline.py      the CLI the scheduler calls (exit 0 ok / 1 stopped)
│   ├── download_bixi.py     real data: discovers the season zips on bixi.com and downloads them
│   └── make_sample_data.py  INSTRUCTOR: seeded replica of the three formats + weather JSON + planted defects
├── sql/schema.sql           gold + ops DDL for Neon
├── tests/                   pytest (registry, cleaning rules, PSI, e2e on sample); ground_truth/ INSTRUCTOR ONLY
├── notebooks/
│   ├── 00_student_template.ipynb
│   └── 01_solution_pipeline_walkthrough.ipynb   INSTRUCTOR ONLY — executed end to end on the sample
├── docs/
│   ├── Sprint2_Brief_Mobilite_Montreal.docx · architecture.svg · deploy_guide.md
└── tools/                   build scripts for notebooks and brief (instructor)
```

## Quick start (students)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # fill MONGODB_URI (Atlas) and DATABASE_URL (Neon); leave empty to run fully local
unzip sprint2_sample_data.zip -d data/   # students: sample files → data/bronze/bixi + data/bronze/weather
# instructor only: python -m src.make_sample_data regenerates them (≈ 15 s)
python -m src.run_pipeline --sample --drift 2021 2023     # ≈ 80 s: bronze → silver → gold → drift
python -m src.run_pipeline --drift 2023 2024
pytest -q
jupyter lab notebooks/00_student_template.ipynb
```

Without credentials the pipeline uses `data/bronze/_mongo_fallback/*.jsonl` and `data/gold.db` (SQLite) — same
code, same tables. With Atlas + Neon it writes there. Create the Postgres schemas once: `psql "$DATABASE_URL" -f sql/schema.sql`
(or let pandas create the tables on first load; the DDL is the reference).

Real data (needs internet): `python -m src.download_bixi --seasons 2021 2023 2024` then
`python -m src.run_pipeline --season 2023` (fetches weather Apr–Nov, processes the 2023 files).

## Instructor notes

- The sample replicates the real formats exactly (column names, `Code` quirk in 2019, `emplacement_pk_*` in 2021,
  epoch-ms UTC in 2022+), so pipelines written against it run unchanged on the real downloads.
- Planted defects and drift, with counts: `tests/ground_truth/ground_truth_sprint2.json`. Do not distribute it,
  `src/make_sample_data.py`, or the solution notebook.
- Solution verified from a fresh copy: make_sample_data → run_pipeline → pytest (7 passed) → executed notebook, zero errors.
- Free tiers: Atlas M0 (512 MB) holds manifests, JSON and logs comfortably; rides never go to Mongo. Neon free tier holds the
  marts (~0.5 M rows for four sample seasons; real seasons add ~0.3 M `station_day` rows each).

## Data licences

BIXI Montréal open data — CC BY 4.0 (Ville de Montréal open-data portal). Open-Meteo — CC BY 4.0. Neither contains personal data.

## Project Status — In Progress

**Last updated:** December 28, 2026

**Current milestone:** Gold layer complete - drift reporting pending

### Progress

- [x] Environment configuration and database connectivity
- [x] Bronze data acquisition and source registration
- [x] Schema registry and historical schema adapters
- [x] Silver cleaning rules and quality gates
- [x] Full-scale BIXI rides processing
- [x] Hourly weather processing
- [x] Gold data marts and idempotency
- [ ] Schema and distribution drift reporting
- [ ] Orchestration and GCP deployment
- [ ] Final architecture documentation and limitations

### Data Processing Results

| Season | Raw Rides | Cleaned Rides | Removed Rides |
|---|---:|---:|---:|
| 2021 | 5,566,351 | 5,481,219 | 85,132 |
| 2023 | 11,790,840 | 11,523,690 | 267,150 |
| 2024 | 13,275,326 | 13,028,484 | 246,842 |
| **Total** | **30,632,517** | **30,033,393** | **599,124** |

- Ride retention rate: 98.04%
- Ride Parquet partitions: 29
- Weather Parquet files: 29
- Silver hourly weather records: 21,242
- Silver rides storage footprint: approximately 1.64 GiB

All ride output counts were independently reconciled against the Parquet metadata and MongoDB cleaning logs.

### Quality Engineering

Development followed an incremental, quality-driven approach using feature branches, pull requests, controlled test datasets and automated regression testing.

Resolved defects include:

- Incorrect season extraction in the BIXI download script.
- Repeated registration of unknown schemas.
- Incorrect cross-chunk duplicate accounting.
- Missing start station handling in the Silver layer.

Hard quality gates remain enforced through Pandera. Defect fixes were verified through Pytest and real-data validation.

### Known Limitations

Full-scale processing was completed locally on a workstation with 16 GB of RAM. Significant memory pressure was observed during the larger seasonal runs.

Although CSV files are read in chunks, the processed chunks are retained before concatenation. This represents a potential scalability limitation.

The weather dataset also contains six missing temperature observations after hourly normalization. These values remain null rather than being artificially imputed.

The instructor ground-truth verification test remains skipped because the reference ground-truth data was not distributed.

The analytical Gold loader has been validated independently. Full CLI orchestration, including season and month selection, remains pending integration testing.

### M06 – Gold Marts and Idempotency

**Status:** Completed and verified.

The Gold layer has been implemented and validated against Neon PostgreSQL using three real BIXI seasons.

| Metric | Result |
|---|---:|
| Seasons processed | 3 |
| Silver monthly partitions | 29 |
| Cleaned rides reconciled | 30,033,393 |
| Gold analytical records | 545,051 |
| Operational audit records | 68 |
| Gold processing time | 252.75 seconds |
| Dynamic reconciliation checks | 27/27 passed |
| Automated regression suite | 22 passed, 1 skipped |
| SQL visualizations | 3 completed |

#### Engineering Improvements

- Atomic partition and operational snapshot replacement.
- Automated rollback and idempotency regression tests.
- Memory-efficient monthly partition processing.
- Correctly weighted seasonal hourly aggregation.
- Backward-compatible monthly Silver reader.
- Data-driven reconciliation using independent Silver metrics.
- Explicit operational schema projection and JSON serialization.
- Refactored Gold entry point with separate analytical and operational loaders.

#### Remaining Milestones

- Drift reporting and interpretation.
- Complete pipeline orchestration validation.
- GCP deployment and scheduled execution.

The instructor-provided ground-truth sample remains unavailable, resulting in one skipped automated test.