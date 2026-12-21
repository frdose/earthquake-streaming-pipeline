

from pyspark.sql import SparkSession
import os

# ─── 1. Spark Session with Hive Support ──────────────────────────────────────
spark = SparkSession.builder \
    .appName("EarthquakeHiveQueries") \
    .config("spark.sql.warehouse.dir", "./hive_warehouse") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

PARQUET_DIR = "/tmp/earthquake_results/parquet"

# ─── 2. Load Parquet into a Hive Table ───────────────────────────────────────
print("\n" + "="*60)
print("  Loading parquet data into Hive table...")
print("="*60)

df = spark.read.parquet(PARQUET_DIR)
df.printSchema()

# Register as a persistent Hive table (survives session restarts)
spark.sql("CREATE DATABASE IF NOT EXISTS earthquakes_db")
spark.sql("USE earthquakes_db")

df.write \
    .mode("overwrite") \
    .format("parquet") \
    .saveAsTable("earthquakes_db.earthquakes")

print(f"  Total records loaded: {df.count()}")
print("  Hive table 'earthquakes_db.earthquakes' ready.\n")

# ─── 3. SQL Queries ───────────────────────────────────────────────────────────

# helper to print query results nicely
def run_query(title, sql):
    print(f"\n{'─'*60}")
    print(f"  {title}")
    print(f"{'─'*60}")
    result = spark.sql(sql)
    result.show(truncate=False)
    return result

# ── Q1: Full table preview ────────────────────────────────────────────────────
run_query(
    "Q1 — Preview first 10 records",
    """
    SELECT id, mag, place, lat, lon, depth,
           dbscan_cluster, kmeans_cluster, is_anomaly, seismic_zone
    FROM earthquakes_db.earthquakes
    LIMIT 10
    """
)

# ── Q2: All anomalies ─────────────────────────────────────────────────────────
run_query(
    "Q2 — All anomaly earthquakes (mag > mean + 2*std)",
    """
    SELECT id, mag, place, lat, lon, depth, seismic_zone
    FROM earthquakes_db.earthquakes
    WHERE is_anomaly = true
    ORDER BY mag DESC
    """
)

# ── Q3: Magnitude statistics ──────────────────────────────────────────────────
run_query(
    "Q3 — Magnitude statistics",
    """
    SELECT
        COUNT(*)            AS total_events,
        ROUND(MIN(mag), 2)  AS min_mag,
        ROUND(MAX(mag), 2)  AS max_mag,
        ROUND(AVG(mag), 2)  AS avg_mag,
        ROUND(STDDEV(mag), 2) AS std_mag
    FROM earthquakes_db.earthquakes
    """
)

# ── Q4: Earthquake count per DBSCAN seismic zone ─────────────────────────────
run_query(
    "Q4 — Earthquake count per seismic zone (DBSCAN)",
    """
    SELECT
        seismic_zone,
        COUNT(*)           AS total_events,
        ROUND(AVG(mag), 2) AS avg_magnitude,
        ROUND(MAX(mag), 2) AS max_magnitude,
        ROUND(AVG(depth), 2) AS avg_depth_km
    FROM earthquakes_db.earthquakes
    GROUP BY seismic_zone
    ORDER BY total_events DESC
    """
)

# ── Q5: Earthquake count per KMeans cluster ───────────────────────────────────
run_query(
    "Q5 — Earthquake count per KMeans cluster",
    """
    SELECT
        kmeans_cluster,
        COUNT(*)           AS total_events,
        ROUND(AVG(mag), 2) AS avg_magnitude,
        ROUND(AVG(depth), 2) AS avg_depth_km
    FROM earthquakes_db.earthquakes
    GROUP BY kmeans_cluster
    ORDER BY kmeans_cluster
    """
)

# ── Q6: Magnitude classification breakdown ────────────────────────────────────
run_query(
    "Q6 — Magnitude classification breakdown",
    """
    SELECT
        CASE
            WHEN mag < 2.0 THEN 'Micro     (< 2.0)'
            WHEN mag < 3.0 THEN 'Minor     (2.0 – 2.9)'
            WHEN mag < 4.0 THEN 'Light     (3.0 – 3.9)'
            WHEN mag < 5.0 THEN 'Moderate  (4.0 – 4.9)'
            WHEN mag < 6.0 THEN 'Strong    (5.0 – 5.9)'
            ELSE                'Major     (6.0+)'
        END AS magnitude_class,
        COUNT(*) AS count
    FROM earthquakes_db.earthquakes
    GROUP BY magnitude_class
    ORDER BY count DESC
    """
)

# ── Q7: Top 10 deepest earthquakes ───────────────────────────────────────────
run_query(
    "Q7 — Top 10 deepest earthquakes",
    """
    SELECT id, mag, place, depth, seismic_zone
    FROM earthquakes_db.earthquakes
    ORDER BY depth DESC
    LIMIT 10
    """
)

# ── Q8: Top 10 strongest earthquakes ─────────────────────────────────────────
run_query(
    "Q8 — Top 10 strongest earthquakes",
    """
    SELECT id, mag, place, lat, lon, depth, seismic_zone, is_anomaly
    FROM earthquakes_db.earthquakes
    ORDER BY mag DESC
    LIMIT 10
    """
)

# ── Q9: Anomaly rate per seismic zone ─────────────────────────────────────────
run_query(
    "Q9 — Anomaly rate per seismic zone",
    """
    SELECT
        seismic_zone,
        COUNT(*)                                         AS total,
        SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END)     AS anomaly_count,
        ROUND(
            SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2
        )                                                AS anomaly_pct
    FROM earthquakes_db.earthquakes
    GROUP BY seismic_zone
    ORDER BY anomaly_pct DESC
    """
)

# ── Q10: Shallow vs Deep earthquakes ─────────────────────────────────────────
run_query(
    "Q10 — Shallow vs Deep earthquake comparison",
    """
    SELECT
        CASE
            WHEN depth < 70  THEN 'Shallow (< 70 km)'
            WHEN depth < 300 THEN 'Intermediate (70–300 km)'
            ELSE                  'Deep (> 300 km)'
        END AS depth_class,
        COUNT(*)           AS count,
        ROUND(AVG(mag), 2) AS avg_mag,
        ROUND(MAX(mag), 2) AS max_mag
    FROM earthquakes_db.earthquakes
    GROUP BY depth_class
    ORDER BY count DESC
    """
)

# ─── 4. Export query results to CSV ──────────────────────────────────────────
print("\n" + "="*60)
print("  Exporting query results to CSV...")
print("="*60)

os.makedirs("./hive_query_results", exist_ok=True)

queries_to_export = {
    "anomalies": """
        SELECT * FROM earthquakes_db.earthquakes
        WHERE is_anomaly = true ORDER BY mag DESC
    """,
    "zone_summary": """
        SELECT seismic_zone,
               COUNT(*) AS total_events,
               ROUND(AVG(mag),2) AS avg_mag,
               ROUND(MAX(mag),2) AS max_mag,
               ROUND(AVG(depth),2) AS avg_depth
        FROM earthquakes_db.earthquakes
        GROUP BY seismic_zone ORDER BY total_events DESC
    """,
    "all_data": """
        SELECT * FROM earthquakes_db.earthquakes
    """
}

for name, sql in queries_to_export.items():
    spark.sql(sql) \
        .coalesce(1) \
        .write.mode("overwrite") \
        .option("header", "true") \
        .csv(f"./hive_query_results/{name}")
    print(f"  Saved: ./hive_query_results/{name}/")

print("\n  All done!")
print("="*60 + "\n")

spark.stop()