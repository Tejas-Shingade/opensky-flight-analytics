"""Bronze layer: raw OpenSky ADS-B state vectors.

Pass-through streaming table from the Marketplace (OpenSharing) source, kept
at full fidelity. Cleaning happens downstream in silver_state_vectors_clean;
this layer's job is ingestion plus data-quality monitoring.

The warn-level expectations below encode the exact anomaly rules measured in
the EDA notebook ("OpenSky Dataset EDA" -> 'EDA Findings & Cleanup Rules'),
so the pipeline's DQ metrics reproduce the EDA violation counts:

    velocity outside 0-400 m/s          102,259 rows
    baro_altitude outside -500..20,000  150,934 rows
    geo_altitude outside -500..20,000    23,607 rows
    vertical_rate outside +/-60 m/s      67,913 rows
    on_ground=true but baro_alt > 500   279,268 rows
    on_ground=true but velocity > 100   320,801 rows
    icao24 not 6-hex / coords out of range /
    true_track out of 0-360                   0 rows

These are warn-level: failing rows are counted in the event log but kept, so
raw violation rates stay observable over time.
"""
from pyspark import pipelines as dp


@dp.table(
    name="bronze_state_vectors",
    comment=(
        "Raw OpenSky ADS-B state vectors, one full UTC day (2026-03-01), "
        "pass-through from marketplace.opensky.state_vectors with EDA-derived "
        "data-quality monitoring. 695,706,186 rows; do not transform here."
    ),
)
@dp.expect_all(
    {
        # Physics rules from the EDA anomaly checks (raw, pre-cleanup values).
        "icao24_is_6_hex": "RLIKE(icao24, '^[0-9A-Fa-f]{6}$')",
        "latitude_in_range": "latitude IS NULL OR (latitude BETWEEN -90 AND 90)",
        "longitude_in_range": "longitude IS NULL OR (longitude BETWEEN -180 AND 180)",
        "true_track_in_range": "true_track IS NULL OR (true_track BETWEEN 0 AND 360)",
        "velocity_in_plausible_range": "velocity IS NULL OR (velocity BETWEEN 0 AND 400)",
        "baro_altitude_in_plausible_range": "baro_altitude IS NULL OR (baro_altitude BETWEEN -500 AND 20000)",
        "geo_altitude_in_plausible_range": "geo_altitude IS NULL OR (geo_altitude BETWEEN -500 AND 20000)",
        "vertical_rate_in_plausible_range": "vertical_rate IS NULL OR (vertical_rate BETWEEN -60 AND 60)",
        "on_ground_not_high": "on_ground IS NOT TRUE OR baro_altitude IS NULL OR (baro_altitude <= 500)",
        "on_ground_not_fast": "on_ground IS NOT TRUE OR velocity IS NULL OR (velocity <= 100)",
        "callsign_not_blank": "callsign IS NULL OR (TRIM(callsign) <> '')",
    }
)
def bronze_state_vectors():
    return spark.readStream.table("marketplace.opensky.state_vectors")
