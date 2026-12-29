Urban Air Quality Data Lakehouse

A local data pipeline that pulls hourly air quality readings across six Indian cities (Mumbai, Mira-Bhayandar, Thane, Navi Mumbai, Delhi, and Bengaluru), streams them through Redpanda, and stores partitioned Parquet files in S3-compatible object storage.
I started this project to work through practical data engineering problems—handling partial API failures without crashing a batch, avoiding small-file bloat in object storage, and separating bad sensor readings before running analytics.

How It Works
Open-Meteo API ---> producer.py ---> Redpanda (Kafka) ---> consumer_bronze.py ---> S3 Bronze (Parquet)
                                           |
                                           +---> aqi_dead_letter (failed API responses)

Download diagram SVG
1. Ingestion (src/ingestion/producer.py): Queries Open-Meteo for current pm2_5, pm10, co, no2, so2, and o3 levels and publishes JSON events to raw_air_quality_telemetry keyed by city. If a request times out or returns invalid JSON, the error is sent to aqi_dead_letter instead of stopping the run.
2. Bronze Sink (src/ingestion/consumer_bronze.py): Polls unread messages from Redpanda, bundles the batch into a single Parquet file using Polars, and writes it to MinIO/Silo under air_quality/ingestion_date=YYYY-MM-DD/. Kafka offsets are committed manually only after the S3 upload succeeds.
3. Next Steps (In Progress): Adding a Silver transformation layer with DuckDB to filter out negative or unrealistic sensor spikes into a quarantine bucket, followed by Indian CPCB AQI calculations and a simple Streamlit view.

Stack

• Broker: Redpanda (confluent-kafka)
• Storage & Querying: MinIO / Silo (S3 API), Parquet, Polars, DuckDB
• Infra: Docker Compose, PostgreSQL

Setup & Running Locally

Start the local containers (make sure Docker Desktop is running):
#bash
docker compose up -d
Use code with caution.
Create a virtual environment and install dependencies:
#bash
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install requests confluent-kafka polars boto3 pyarrow duckdb pytest streamlit
Use code with caution.
Run the producer and Bronze consumer:
#bash
python src/ingestion/producer.py
python src/ingestion/consumer_bronze.py
Use code with caution.
You can inspect the uploaded Parquet files in the storage web console at http://localhost:9001 under the bronze bucket.

Notes & Trade-offs

• Why Redpanda instead of Apache Kafka: Runs in a single lightweight container (~512MB RAM) with no Zookeeper dependency while using the standard Kafka wire protocol.
• Why manual offset commits: Auto-commit is turned off in consumer_bronze.py so if the script fails mid-upload, Redpanda replays the batch on the next run instead of dropping data.
• Why batch into Parquet: Writing one JSON file per city per hour creates thousands of tiny files over time; buffering each run into a single date-partitioned Parquet file keeps DuckDB scans fast.