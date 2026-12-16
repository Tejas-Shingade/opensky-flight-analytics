# opensky-flight-analytics

End-to-end flight data platform on Databricks: Spark Declarative Pipeline (bronze→silver→gold), AI/BI dashboard, Genie agent, and ML flight-phase model over 695M OpenSky ADS-B state vectors.

## The dashboard

![OpenSky Flights dashboard](dashboard.png)

*The published AI/BI dashboard: total state vectors / tracked aircraft / average velocity KPIs, the altitude and hourly-volume distributions, and a live map of the latest position of every tracked aircraft, colored by speed.*

## What this project does

One full UTC day (2026-03-01) of OpenSky ADS-B state vectors — 695,706,186 records from 54,093 aircraft — is cleaned, governed, and served through a medallion architecture:

* **Bronze** (`bronze_state_vectors`): raw pass-through from the marketplace source, wrapped in 11 warn-level data-quality expectations that encode the EDA anomaly rules (implausible velocity/altitude/vertical-rate values, on-ground state confusion, blank callsigns).
* **Silver** (`silver_state_vectors_clean`): the six EDA cleanup rules applied — out-of-range physics values nulled, on-ground-but-high-altitude rows corrected to airborne, callsigns trimmed — plus a derived `region` column (AMER/EMEA/APAC longitude bands).
* **Gold** (`gold_state_vectors_{amer,emea,apac}`): positioned, cleaned rows per region (386M / 183M / 87M), clustered by `icao24`, guarded by drop/warn expectations.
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
