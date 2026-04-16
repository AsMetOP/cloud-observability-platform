"""
spark-consumer/consumer.py

PySpark Structured Streaming job that:
1. Reads raw metrics from Kafka
2. Writes raw records to TimescaleDB raw_metrics
3. Computes 5-minute windowed averages → aggregated_metrics
4. Runs Z-score anomaly detection → anomalies table
"""

import json
import logging
import os
import time
from collections import deque
from datetime import datetime, timezone

import numpy as np
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("spark-consumer")

# ---------------------------------------------------------------------------
# Config from environment
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "infrastructure-metrics")
TS_HOST = os.getenv("TIMESCALE_HOST", "timescaledb")
TS_PORT = os.getenv("TIMESCALE_PORT", "5432")
TS_DB = os.getenv("TIMESCALE_DB", "observability")
TS_USER = os.getenv("TIMESCALE_USER", "admin")
TS_PASSWORD = os.getenv("TIMESCALE_PASSWORD", "admin123")

JDBC_URL = f"jdbc:postgresql://{TS_HOST}:{TS_PORT}/{TS_DB}"
JDBC_PROPS = {
    "user": TS_USER,
    "password": TS_PASSWORD,
    "driver": "org.postgresql.Driver",
}
JDBC_JAR = "/opt/spark-jars/postgresql-42.7.1.jar"

# Z-score thresholds
Z_WARNING = 2.5
Z_CRITICAL = 3.5
# Rolling window size for z-score calculation (last N readings per server+metric)
ZSCORE_WINDOW = 50

# ---------------------------------------------------------------------------
# In-memory rolling buffers for Z-score computation
# server_id -> metric_name -> deque of recent values
# ---------------------------------------------------------------------------
rolling_buffers: dict[str, dict[str, deque]] = {}
METRIC_NAMES = ["cpu_percent", "memory_percent", "disk_percent", "network_mbps"]


def get_buffer(server_id: str, metric: str) -> deque:
    if server_id not in rolling_buffers:
        rolling_buffers[server_id] = {m: deque(maxlen=ZSCORE_WINDOW) for m in METRIC_NAMES}
    return rolling_buffers[server_id][metric]


def compute_zscore(server_id: str, metric: str, value: float) -> float | None:
    buf = get_buffer(server_id, metric)
    buf.append(value)
    if len(buf) < 10:  # need at least 10 readings
        return None
    arr = np.array(buf)
    mean = arr.mean()
    std = arr.std()
    if std < 1e-9:
        return None
    return float((value - mean) / std)


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------
def get_db_conn():
    return psycopg2.connect(
        host=TS_HOST,
        port=int(TS_PORT),
        dbname=TS_DB,
        user=TS_USER,
        password=TS_PASSWORD,
    )


def wait_for_db(max_retries: int = 30, delay: int = 5):
    for attempt in range(1, max_retries + 1):
        try:
            conn = get_db_conn()
            conn.close()
            logger.info("TimescaleDB is ready.")
            return
        except Exception as exc:
            logger.warning(
                "TimescaleDB not ready (attempt %d/%d): %s. Retrying in %ds…",
                attempt,
                max_retries,
                exc,
                delay,
            )
            time.sleep(delay)
    raise RuntimeError("Could not connect to TimescaleDB after %d retries" % max_retries)


def insert_raw_metric(conn, row: dict):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw_metrics (time, server_id, cpu_percent, memory_percent, disk_percent, network_mbps)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                row["timestamp"],
                row["server_id"],
                row["cpu_percent"],
                row["memory_percent"],
                row["disk_percent"],
                row["network_mbps"],
            ),
        )
    conn.commit()


def insert_anomaly(conn, server_id: str, ts: str, metric: str, value: float, z: float):
    severity = "CRITICAL" if abs(z) > Z_CRITICAL else "WARNING"
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO anomalies (time, server_id, metric_name, value, z_score, severity)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (ts, server_id, metric, value, round(z, 4), severity),
        )
    conn.commit()
    logger.info(
        "ANOMALY [%s] %s / %s  value=%.2f  z=%.2f",
        severity, server_id, metric, value, z,
    )


# ---------------------------------------------------------------------------
# Aggregation helpers (manual micro-batch approach)
# We accumulate a micro-batch of rows and flush 5-minute aggregations
# ---------------------------------------------------------------------------
agg_buffer: dict[str, list] = {}   # server_id -> list of rows in current window
agg_window_start: str | None = None
AGG_WINDOW_SECONDS = 300  # 5 minutes


def get_window_key(ts_str: str) -> str:
    """Floor timestamp to the nearest 5-minute boundary."""
    dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    floored = dt.replace(
        minute=(dt.minute // 5) * 5,
        second=0,
        microsecond=0,
    )
    return floored.isoformat()


def flush_aggregation(conn):
    global agg_buffer
    if not agg_buffer:
        return
    for server_id, rows in agg_buffer.items():
        if not rows:
            continue
        cpus = [r["cpu_percent"] for r in rows]
        mems = [r["memory_percent"] for r in rows]
        disks = [r["disk_percent"] for r in rows]
        nets = [r["network_mbps"] for r in rows]
        window_start = get_window_key(rows[0]["timestamp"])
        # window_end is 5 minutes later
        from datetime import timedelta
        ws_dt = datetime.fromisoformat(window_start)
        we_dt = ws_dt + timedelta(minutes=5)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO aggregated_metrics
                        (window_start, window_end, server_id, avg_cpu, avg_memory, avg_disk, avg_network)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                    """,
                    (
                        ws_dt.isoformat(),
                        we_dt.isoformat(),
                        server_id,
                        round(float(np.mean(cpus)), 4),
                        round(float(np.mean(mems)), 4),
                        round(float(np.mean(disks)), 4),
                        round(float(np.mean(nets)), 4),
                    ),
                )
            conn.commit()
            logger.info(
                "Aggregation flushed: %s window=%s rows=%d",
                server_id, window_start, len(rows),
            )
        except Exception as exc:
            logger.error("Error flushing aggregation for %s: %s", server_id, exc)
            conn.rollback()
    agg_buffer = {}


# ---------------------------------------------------------------------------
# Spark message schema
# ---------------------------------------------------------------------------
METRIC_SCHEMA = StructType([
    StructField("server_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("cpu_percent", DoubleType(), True),
    StructField("memory_percent", DoubleType(), True),
    StructField("disk_percent", DoubleType(), True),
    StructField("network_mbps", DoubleType(), True),
])


# ---------------------------------------------------------------------------
# Per-micro-batch processing function
# ---------------------------------------------------------------------------
def process_batch(batch_df, epoch_id: int):
    global agg_window_start

    if batch_df.isEmpty():
        return

    rows = batch_df.collect()
    logger.info("Epoch %d: processing %d rows", epoch_id, len(rows))

    try:
        conn = get_db_conn()
    except Exception as exc:
        logger.error("DB connection failed in epoch %d: %s", epoch_id, exc)
        return

    try:
        for row in rows:
            record = row.asDict()

            # ── 1. Write raw metric ─────────────────────────────────────────
            try:
                insert_raw_metric(conn, record)
            except Exception as exc:
                logger.error("Raw insert error: %s", exc)
                conn.rollback()

            # ── 2. Accumulate for aggregation ───────────────────────────────
            sid = record["server_id"]
            win_key = get_window_key(record["timestamp"])

            if agg_window_start is None:
                agg_window_start = win_key

            if win_key != agg_window_start:
                # Window rolled over — flush previous window
                flush_aggregation(conn)
                agg_window_start = win_key

            if sid not in agg_buffer:
                agg_buffer[sid] = []
            agg_buffer[sid].append(record)

            # ── 3. Z-score anomaly detection ────────────────────────────────
            for metric in METRIC_NAMES:
                value = record[metric]
                z = compute_zscore(sid, metric, value)
                if z is not None and abs(z) >= Z_WARNING:
                    try:
                        insert_anomaly(conn, sid, record["timestamp"], metric, value, z)
                    except Exception as exc:
                        logger.error("Anomaly insert error: %s", exc)
                        conn.rollback()

        # Opportunistic aggregation flush every 10 epochs
        if epoch_id % 10 == 0:
            flush_aggregation(conn)

    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    # Give Kafka time to start (Kafka is slow to elect leaders)
    logger.info("Waiting 45 seconds for Kafka and TimescaleDB to be fully ready…")
    time.sleep(45)

    wait_for_db()

    logger.info("Initializing SparkSession…")
    spark = (
        SparkSession.builder.appName("CloudObservabilityConsumer")
        .config("spark.jars", ",".join([
            "/opt/spark-jars/spark-sql-kafka-0-10_2.12-3.5.0.jar",
            "/opt/spark-jars/kafka-clients-3.4.0.jar",
            "/opt/spark-jars/spark-token-provider-kafka-0-10_2.12-3.5.0.jar",
            "/opt/spark-jars/commons-pool2-2.11.1.jar",
            "/opt/spark-jars/postgresql-42.7.1.jar",
        ]))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.host", "spark-consumer")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession created.")

    # Read from Kafka
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse JSON payload
    parsed_df = (
        kafka_df
        .select(
            F.from_json(
                F.col("value").cast("string"),
                METRIC_SCHEMA,
            ).alias("data")
        )
        .select("data.*")
        .filter(F.col("server_id").isNotNull())
    )

    # Start the streaming query — process each micro-batch
    query = (
        parsed_df.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoint")
        .trigger(processingTime="5 seconds")
        .start()
    )

    logger.info("Streaming query started. Waiting for data…")
    query.awaitTermination()


if __name__ == "__main__":
    main()
