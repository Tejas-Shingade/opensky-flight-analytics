"""Gold layer: cleaned OpenSky state vectors over the AMER region.

One of three regional gold tables (AMER / EMEA / APAC) produced from the
silver cleaned layer. Region bands are approximate ICAO corridors on
longitude: AMER = [-180, -30) degrees.

Downstream consumers: per-region Genie metrics, the APAC route-map Databricks
app, and ML feature preparation, so the schema keeps identity (icao24,
callsign), position (lat/lon, both altitudes), and motion (velocity,
true_track, vertical_rate, on_ground) columns.

Rows with null coordinates (no position fix, ~5.8% of raw vectors) are
excluded per EDA cleanup rule 5, and post-cleanup physics expectations guard
the output. Clustering on icao24 supports per-aircraft access patterns.
"""
from pyspark import pipelines as dp


@dp.table(
    name="gold_state_vectors_amer",
    comment=(
        "Cleaned OpenSky ADS-B state vectors over the AMER region "
        "(longitude in [-180, -30)), one full UTC day (2026-03-01). "
        "Positioned rows only (latitude/longitude non-null)."
    ),
    cluster_by=["icao24"],
)
@dp.expect_or_drop(
    "has_coordinates",
    "latitude IS NOT NULL AND longitude IS NOT NULL",
)
@dp.expect(
    "velocity_in_plausible_range",
    "velocity IS NULL OR (velocity BETWEEN 0 AND 400)",
)
@dp.expect(
    "altitudes_in_plausible_range",
    "(baro_altitude IS NULL OR (baro_altitude BETWEEN -500 AND 20000)) "
    "AND (geo_altitude IS NULL OR (geo_altitude BETWEEN -500 AND 20000))",
)
@dp.expect(
    "vertical_rate_in_plausible_range",
    "vertical_rate IS NULL OR (vertical_rate BETWEEN -60 AND 60)",
)
@dp.expect(
    "on_ground_not_high",
    "on_ground IS NOT TRUE OR baro_altitude IS NULL OR (baro_altitude <= 500)",
)
def gold_state_vectors_amer():
    return (
        spark.readStream.table("silver_state_vectors_clean")
        .where("region = 'AMER' AND latitude IS NOT NULL AND longitude IS NOT NULL")
        .select(
            "icao24",
            "callsign",
            "time_position",
            "last_contact",
            "latitude",
            "longitude",
            "baro_altitude",
            "geo_altitude",
            "velocity",
            "true_track",
            "vertical_rate",
            "on_ground",
            "squawk",
            "alert",
            "spi",
            "region",
        )
    )
