# opensky-flight-analytics

End-to-end flight data platform on Databricks: Spark Declarative Pipeline (bronze→silver→gold), AI/BI dashboard, Genie agent, and ML flight-phase model over 695M OpenSky ADS-B state vectors.

## The dashboard

![OpenSky Flights dashboard](dashboard.png)

*The published AI/BI dashboard: total state vectors / tracked aircraft / average velocity KPIs, the altitude and hourly-volume distributions, and a live map of the latest position of every tracked aircraft, colored by speed.*

## What this project does

One full UTC day (2026-03-01) of OpenSky ADS-B state vectors — 695,706,186 records from 54,093 aircraft — is cleaned, governed, and served through a medallion architecture:

#### Bronze — `bronze_state_vectors` (raw ingestion + quality monitoring)

A pass-through streaming table from the Marketplace (Delta Sharing) source `marketplace.opensky.state_vectors`: **695,706,186 rows** from **54,093 aircraft**, covering one full UTC day (2026-03-01). Nothing is transformed or dropped here — cleaning happens downstream; this layer's job is full-fidelity ingestion plus observability.

It carries **11 warn-level data-quality expectations** that encode the anomaly rules measured during EDA, so the pipeline's DQ metrics reproduce the EDA violation counts exactly:

| Expectation | Rule | Violations (this day) |
| --- | --- | --- |
| `icao24_is_6_hex` | transponder ID must be 6 hex chars | 0 |
| `latitude_in_range` / `longitude_in_range` | lat in [−90, 90], lon in [−180, 180] | 0 |
| `true_track_in_range` | heading in [0, 360]° | 0 |
| `velocity_in_plausible_range` | 0–400 m/s | 102,259 |
| `baro_altitude_in_plausible_range` | −500..20,000 m | 150,934 |
| `geo_altitude_in_plausible_range` | −500..20,000 m | 23,607 |
| `vertical_rate_in_plausible_range` | ±60 m/s | 67,913 |
| `on_ground_not_high` | on ground but baro_altitude > 500 m | 279,268 |
| `on_ground_not_fast` | on ground but velocity > 100 m/s | 320,801 |
| `callsign_not_blank` | blank / space-padded callsign | 2,829,668 |

*Warn level* means failing rows are **counted, not dropped** — raw violation rates stay observable over time.

#### Silver — `silver_state_vectors_clean` (cleaning + enrichment)

Applies the six cleanup rules derived in EDA, one row per input (still **695,706,186 rows**):

1. **Implausible velocity → NULL**: values outside 0–400 m/s (raw max ≈ 2,832 m/s is a garbled ADS-B decode).
2. **Implausible altitudes → NULL**: `baro_altitude` / `geo_altitude` outside −500..20,000 m.
3. **Implausible vertical rate → NULL**: outside ±60 m/s.
4. **Surface-state fix**: `on_ground=true` with *raw* `baro_altitude > 500 m` → corrected to airborne (`on_ground=FALSE`). Runs first, on raw values, before rule 2.
5. **Callsign normalization**: `TRIM` every callsign; NULL/blank (~3.1% combined) → `'unknown'`.
6. **Region derivation** from longitude: AMER [−180, −30) · EMEA [−30, 60) · APAC [60, 180); NULL when the vector has no position fix.

Also: a warn-only expectation on non-null coordinates — ~5.8% of vectors have no position fix and are **kept** here (a state vector without a fix is still valid telemetry), and the table is **clustered by `region`** so the regional gold tables prune efficiently.

#### Gold — `gold_state_vectors_{amer,emea,apac}` (analysis-ready)

Per-region tables of **positioned, cleaned rows only**:

* `has_coordinates` is an *expect_or_drop*: the **40,129,303 no-fix rows (5.77%)** are dropped here, matching the EDA null-coordinate rate exactly.
* Resulting volumes: **AMER 386,217,895 · EMEA 182,507,868 · APAC 86,851,120** = **655,576,883 rows** (reconciles to silver minus no-fix rows).
* Physics expectations guard the output (velocity ≤ 400 m/s, altitudes ≤ 20,000 m, |vertical_rate| ≤ 60 m/s, no on-ground-above-500 m).
* 16 curated columns (identity, position, motion, flags, region), **clustered by `icao24`** for per-aircraft analytics.
* Verified invariants: max velocity 399.9 m/s, max altitude 19,995 m, max |vertical_rate| 59.8 m/s, zero bad callsigns, zero misassigned regions.

* **Orchestration**: a multi-task Lakeflow Job refreshes the pipeline, then a validation notebook reconciles row counts across layers and re-checks every cleanup invariant — scheduled daily at 06:00 UTC.
* **Serving**: an AI/BI dashboard (KPIs, altitude histogram, hourly volume, live aircraft map), a Genie agent over the cleaned tables, and a Unity Catalog-registered flight-phase classifier (ground / climb / cruise / descent / low-level) with holdout accuracy 0.9995.

## Repository layout

```
├── databricks.yml                       # bundle config (dev target)
├── resources/
│   ├── opensky_pipeline.yml              # Spark Declarative Pipeline resource
│   └── opensky_job.yml                   # multi-task job resource (daily 06:00 UTC)
└── src/transformations/
    ├── bronze/bronze_state_vectors.py
    ├── silver/silver_state_vectors_clean.py
    └── gold/gold_state_vectors_{amer,emea,apac}.py
```

## Deploying

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

In development mode, deployed resource names get a `[dev <user>]` prefix so they don't collide with the production pipeline and job.

> Note: the pipeline reads `marketplace.opensky.state_vectors`, a Marketplace (Delta Sharing) source installed in the source workspace. Install the same listing in your workspace (or point `bronze_state_vectors.py` at your own table) before deploying.

## Data quality

Bronze expectations reproduce the EDA anomaly counts exactly, so raw violation rates stay observable over time (e.g., 102,259 rows with velocity outside 0–400 m/s; 150,934 with baro-altitude outside −500..20,000 m; 5.8% of vectors without a position fix, dropped only at gold).

## License

Provided as-is for learning/demo purposes.
