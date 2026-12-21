# Real-Time Earthquake Clustering and Anomaly Detection

A streaming data pipeline that ingests earthquake events from the [USGS API](https://earthquake.usgs.gov/fdsnws/event/1/), groups them into seismic zones, flags unusually strong events, and shows the results on a web dashboard. Built for a Big Data Technologies course.

![TREMOR dashboard: world map of clustered earthquakes with filters, anomaly alerts, active seismic zones, and a magnitude chart](docs/dashboard.jpg)

## Architecture

```
USGS API -> Python producer -> Kafka -> Spark Structured Streaming -> JSON    -> Flask dashboard
                                        (DBSCAN, K-Means, anomalies) -> Parquet -> Hive / Spark SQL
```

| Folder | Purpose |
| --- | --- |
| `producer/` | Fetches earthquakes (magnitude 1.0+) and publishes them to the `earthquakes` Kafka topic |
| `spark/streaming_job.py` | Cleans each micro-batch, clusters it, and flags anomalies |
| `spark/hive_query.py` | Loads the Parquet output into a Hive table, runs 10 analysis queries, and exports CSVs |
| `dashboard/` | Flask dashboard and JSON API |
| `hive_results/` | Sample exported results |

The producer simulates a live stream by replaying the last 30 days, one day every 20 seconds, then starting over.

## Methods

- **DBSCAN** (`eps=2.0` degrees, `min_samples=3`) finds dense seismic zones and marks isolated events as noise.
- **K-Means** (up to 5 clusters) provides a baseline for comparison.
- **Anomaly detection** flags events with magnitude above the batch mean plus 2 standard deviations.

Clustering runs separately on each micro-batch, so a cluster number does not necessarily refer to the same region in different batches.

## Running it

Requires Docker with Docker Compose, and an internet connection.

```bash
docker compose up --build
```

Then open <http://localhost:5000>. The first results can take a few minutes to appear while Kafka and Spark start.

Once Spark has written some data, run the Hive queries. The `spark-hive` container also starts with the rest of the stack, but it exits with an error if no Parquet data exists yet:

```bash
docker compose up spark-hive
docker cp spark-hive:/app/hive_query_results ./hive_query_results
```

To stop everything, run `docker compose down`. Add `-v` to delete the stored results too.

## API

- `GET /api/data`: events, summary statistics, anomalies, and zone counts
- `GET /api/status`: number of processed batches and the most recent files

## Data source

Earthquake data from the U.S. Geological Survey (USGS) Earthquake Hazards Program.

## Credits

Created by:

- Rana Alsattari
- Raghad Tarkhan
- Frdose Babiker
