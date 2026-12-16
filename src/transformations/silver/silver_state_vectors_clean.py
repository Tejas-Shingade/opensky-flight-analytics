"""Silver layer: cleaned OpenSky state vectors.

Applies the six cleanup rules verified in the EDA notebook
("OpenSky Dataset EDA" -> 'EDA Findings & Cleanup Rules'):

1. Null `velocity` outside 0-400 m/s (raw max ~2,832 m/s is a garbled decode).
2. Null `baro_altitude` / `geo_altitude` outside -500..20,000 m.
3. Null `vertical_rate` outside +/-60 m/s.
4. Treat on_ground=true with RAW baro_altitude > 500 m as airborne (the
   surface flag is set to FALSE; applied BEFORE rule 2 so it uses raw values).
5. Geospatial outputs require non-null latitude/longitude: rows are kept here
   (a state vector without a fix is still valid telemetry), but the regional
   gold tables filter on coordinates. The warn expectation below records the
   raw ~5.8% null-coordinate rate so it stays traceable to the EDA.
6. TRIM(callsign); null or blank callsigns (~3.1% combined) become 'unknown'.

Also derives `region` from longitude (approximate ICAO corridor bands:
AMER [-180, -30), EMEA [-30, 60), APAC [60, 180]) so the regional gold tables
can prune on it. Silver is clustered by region for that same reason.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="silver_state_vectors_clean",
    comment=(
        "OpenSky state vectors with EDA cleanup rules applied: implausible "
        "velocity/altitude/vertical-rate values nulled, on_ground/airborne "
        "confusion corrected, callsigns trimmed ('unknown' when missing), and "
        "region derived from longitude (AMER / EMEA / APAC)."
    ),
    cluster_by=["region"],
)
@dp.expect(
    "coordinates_present",
    # Warn only: ~5.8% of raw vectors have no position fix (edge-of-coverage).
    # Gold tables drop these; here they are kept for telemetry completeness.
    "latitude IS NOT NULL AND longitude IS NOT NULL",
)
def silver_state_vectors_clean():
    raw = spark.readStream.table("bronze_state_vectors")
    trimmed_callsign = F.trim(F.col("callsign"))

    return (
        raw
        # Rule 4 first, using the RAW baro_altitude: a surface report above
        # 500 m is state confusion -> treat as airborne.
        .withColumn(
            "on_ground",
            F.when(
                (F.col("on_ground") == F.lit(True)) & (F.col("baro_altitude") > 500),
                F.lit(False),
            ).otherwise(F.col("on_ground")),
        )
        # Rules 1-3: keep the value only when physically plausible, else NULL.
        .withColumn("velocity", F.when(F.col("velocity").between(0, 400), F.col("velocity")))
        .withColumn(
            "baro_altitude",
            F.when(F.col("baro_altitude").between(-500, 20000), F.col("baro_altitude")),
        )
        .withColumn(
            "geo_altitude",
            F.when(F.col("geo_altitude").between(-500, 20000), F.col("geo_altitude")),
        )
        .withColumn(
            "vertical_rate",
            F.when(F.col("vertical_rate").between(-60, 60), F.col("vertical_rate")),
        )
        # Rule 6: TRIM, then map null/blank to 'unknown'.
        .withColumn(
            "callsign",
            F.coalesce(F.nullif(trimmed_callsign, F.lit("")), F.lit("unknown")),
        )
        # Region bands from longitude (null coordinates -> null region;
        # gold tables exclude those rows via the coordinates filter).
        .withColumn(
            "region",
            F.when(F.col("longitude") >= 60, F.lit("APAC"))
            .when(F.col("longitude") >= -30, F.lit("EMEA"))
            .when(F.col("longitude") >= -180, F.lit("AMER"))
            .otherwise(F.lit(None).cast("string")),
        )
    )
