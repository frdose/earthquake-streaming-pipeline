from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf, window, count, max as spark_max
from pyspark.sql.types import *
import json
import os

# ─── 1. Spark Session ────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("EarthquakeClusterDetection") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ─── 2. Schema ───────────────────────────────────────────────────────────────
schema = StructType([
    StructField("id",          StringType()),
    StructField("mag",         DoubleType()),
    StructField("place",       StringType()),
    StructField("time",        LongType()),
    StructField("coordinates", ArrayType(DoubleType()))
])

# ─── 3. Read Stream from Kafka ────────────────────────────────────────────────
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "earthquakes") \
    .option("startingOffsets", "earliest") \
    .load()

# ─── 4. Parse + Clean ─────────────────────────────────────────────────────────
parsed = raw.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select(
        col("data.id"),
        col("data.mag"),
        col("data.place"),
        col("data.time"),
        col("data.coordinates")[0].alias("lon"),
        col("data.coordinates")[1].alias("lat"),
        col("data.coordinates")[2].alias("depth")
    ) \
    .filter(
        col("mag").isNotNull() &
        col("lat").isNotNull() &
        col("lon").isNotNull()
    )

# ─── 5. ML Functions ──────────────────────────────────────────────────────────

def run_dbscan(lats, lons, mags):
    """DBSCAN clustering on lat/lon — best for geospatial data"""
    try:
        from sklearn.cluster import DBSCAN
        import numpy as np
        X = np.array(list(zip(lats, lons)))
        db = DBSCAN(eps=2.0, min_samples=3, metric="euclidean").fit(X)
        return [int(l) for l in db.labels_]
    except Exception:
        return [-1] * len(lats)

def run_kmeans(lats, lons, mags):
    """KMeans baseline clustering"""
    try:
        from sklearn.cluster import KMeans
        import numpy as np
        X = np.array(list(zip(lats, lons)))
        k = min(5, len(X))
        km = KMeans(n_clusters=k, random_state=42, n_init=10).fit(X)
        return [int(l) for l in km.labels_]
    except Exception:
        return [0] * len(lats)

def detect_anomalies(mags):
    """Flag earthquakes with magnitude > mean + 2*std as anomalies"""
    try:
        import numpy as np
        arr = np.array(mags, dtype=float)
        mean, std = arr.mean(), arr.std()
        threshold = mean + 2 * std
        return [bool(m > threshold) for m in mags]
    except Exception:
        return [False] * len(mags)

def label_seismic_zone(dbscan_label):
    """Human-readable zone label"""
    if dbscan_label == -1:
        return "noise / isolated event"
    return f"seismic zone {dbscan_label}"

# ─── 6. Batch Processing Function ─────────────────────────────────────────────
OUTPUT_DIR  = "/tmp/earthquake_results"
PARQUET_DIR = "/tmp/earthquake_results/parquet"

os.makedirs(OUTPUT_DIR,  exist_ok=True)
os.makedirs(PARQUET_DIR, exist_ok=True)

batch_counter = [0]

def process_batch(df, epoch_id):
    if df.count() == 0:
        return

    rows = df.collect()
    lats  = [r["lat"] for r in rows]
    lons  = [r["lon"] for r in rows]
    mags  = [r["mag"] for r in rows]

    # Run ML
    dbscan_labels = run_dbscan(lats, lons, mags)
    kmeans_labels = run_kmeans(lats, lons, mags)
    anomaly_flags = detect_anomalies(mags)

    # Build enriched records
    results = []
    for i, r in enumerate(rows):
        zone = label_seismic_zone(dbscan_labels[i])
        results.append({
            "id":             r["id"],
            "mag":            r["mag"],
            "place":          r["place"],
            "lat":            r["lat"],
            "lon":            r["lon"],
            "depth":          r["depth"],
            "dbscan_cluster": dbscan_labels[i],
            "kmeans_cluster": kmeans_labels[i],
            "is_anomaly":     anomaly_flags[i],
            "seismic_zone":   zone,
        })

    # ── Console output ──
    anomalies = [r for r in results if r["is_anomaly"]]
    zones     = set(r["seismic_zone"] for r in results if r["dbscan_cluster"] >= 0)

    print(f"\n{'='*60}")
    print(f"  BATCH {epoch_id} — {len(results)} earthquakes processed")
    print(f"{'='*60}")
    print(f"  DBSCAN seismic zones found : {len(zones)}")
    print(f"  KMeans clusters            : {min(5, len(results))}")
    print(f"  Anomalies detected         : {len(anomalies)}")

    if anomalies:
        print(f"\n  !!!  ANOMALY ALERTS:")
        for a in anomalies:
            print(f"     M{a['mag']} — {a['place']} ({a['lat']:.2f}, {a['lon']:.2f})")

    if zones:
        print(f"\n  Active seismic zones:")
        for z in sorted(zones):
            count_in_zone = sum(1 for r in results if r["seismic_zone"] == z)
            print(f"     {z}: {count_in_zone} events")

    print(f"{'='*60}\n")

    # ── Save to JSON (for dashboard to read) ──
    out_path = f"{OUTPUT_DIR}/batch_{epoch_id}.json"
    with open(out_path, "w") as f:
        json.dump(results, f)
    print(f"  JSON saved to {out_path}")

    # ── Save to Parquet (for Hive queries) ──
    result_df = spark.createDataFrame(results)
    result_df.write.mode("append").parquet(PARQUET_DIR)
    print(f"  Parquet saved to {PARQUET_DIR}")

    batch_counter[0] += 1

# ─── 7. Run Streaming Query ───────────────────────────────────────────────────
query = parsed.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("append") \
    .trigger(processingTime="15 seconds") \
    .start()

print("Earthquake Cluster Detection pipeline started...")
print("Waiting for data from Kafka...\n")

query.awaitTermination()