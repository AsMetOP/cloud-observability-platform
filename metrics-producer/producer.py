"""
metrics-producer/producer.py
Simulates infrastructure metrics for 5 fictional servers and publishes
them to a Kafka topic every 2 seconds.
"""

import json
import logging
import math
import os
import random
import threading
import time
from datetime import datetime, timezone

import numpy as np
from fastapi import FastAPI
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("metrics-producer")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "infrastructure-metrics")
PUBLISH_INTERVAL = 2  # seconds between metric batches

# ---------------------------------------------------------------------------
# Server definitions
# ---------------------------------------------------------------------------
SERVERS = [
    {
        "id": "server-01",
        "cpu_base": 60.0,
        "mem_base": 70.0,
        "disk_base": 40.0,
        "phase_offset": 0.0,
    },
    {
        "id": "server-02",
        "cpu_base": 45.0,
        "mem_base": 60.0,
        "disk_base": 35.0,
        "phase_offset": math.pi / 4,
    },
    {
        "id": "server-03",
        "cpu_base": 70.0,
        "mem_base": 75.0,
        "disk_base": 50.0,
        "phase_offset": math.pi / 2,
    },
    {
        "id": "server-04",
        "cpu_base": 55.0,
        "mem_base": 65.0,
        "disk_base": 45.0,
        "phase_offset": 3 * math.pi / 4,
    },
    {
        "id": "server-05",
        "cpu_base": 80.0,
        "mem_base": 85.0,
        "disk_base": 60.0,
        "phase_offset": math.pi,
    },
]

# ---------------------------------------------------------------------------
# State tracking (mutable per run)
# ---------------------------------------------------------------------------
disk_increments = {s["id"]: 0.0 for s in SERVERS}  # cumulative disk growth
cycle_counter = 0

# ---------------------------------------------------------------------------
# Kafka producer factory with retry
# ---------------------------------------------------------------------------
def create_kafka_producer(max_retries: int = 20, delay: int = 5) -> KafkaProducer:
    for attempt in range(1, max_retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
            )
            logger.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            logger.warning(
                "Kafka not ready (attempt %d/%d). Retrying in %ds…",
                attempt,
                max_retries,
                delay,
            )
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after %d attempts" % max_retries)


# ---------------------------------------------------------------------------
# Metric generation helpers
# ---------------------------------------------------------------------------
def clamp(value: float, lo: float = 0.0, hi: float = 100.0) -> float:
    return max(lo, min(hi, value))


def generate_metrics(server: dict, t: float, anomaly_target: dict | None) -> dict:
    """Generate a single metric snapshot for one server."""
    sid = server["id"]
    phase = server["phase_offset"]

    # CPU: base + slow sine wave (10-min period) + gaussian noise
    cpu = server["cpu_base"] + 8 * math.sin(t / 600 + phase) + np.random.normal(0, 2.5)

    # Memory: base + slight sine (different period) + noise
    mem = server["mem_base"] + 5 * math.sin(t / 900 + phase + 1) + np.random.normal(0, 1.5)

    # Disk: slowly growing + tiny noise
    disk_increments[sid] += random.uniform(0.001, 0.005)
    disk = server["disk_base"] + disk_increments[sid] + np.random.normal(0, 0.3)

    # Network: random with occasional bursty spikes
    if random.random() < 0.08:  # 8% chance of burst
        net = random.uniform(150, 400)
    else:
        net = random.uniform(10, 200) + 30 * math.sin(t / 300 + phase)
        net = max(5, net)

    # Inject anomaly spike if this server+metric is selected
    if anomaly_target and anomaly_target["server"] == sid:
        metric = anomaly_target["metric"]
        logger.info("🔴 Injecting anomaly on %s / %s", sid, metric)
        if metric == "cpu":
            cpu *= 2.5
        elif metric == "memory":
            mem *= 2.5
        elif metric == "disk":
            disk = min(disk * 1.8, 98.0)
        elif metric == "network":
            net *= 3.0

    return {
        "server_id": sid,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "cpu_percent": round(clamp(cpu), 2),
        "memory_percent": round(clamp(mem), 2),
        "disk_percent": round(clamp(disk, 0, 99.5), 2),
        "network_mbps": round(max(0, net), 2),
    }


# ---------------------------------------------------------------------------
# Background publishing loop
# ---------------------------------------------------------------------------
def publishing_loop():
    global cycle_counter

    producer = create_kafka_producer()

    logger.info("Starting metric publication to topic '%s'", KAFKA_TOPIC)

    while True:
        t = time.time()
        cycle_counter += 1

        # Every 60 cycles (~2 min), inject an anomaly for one random server/metric
        anomaly_target = None
        if cycle_counter % 60 == 0:
            anomaly_target = {
                "server": random.choice(SERVERS)["id"],
                "metric": random.choice(["cpu", "memory", "network"]),
            }

        for server in SERVERS:
            payload = generate_metrics(server, t, anomaly_target)
            try:
                producer.send(KAFKA_TOPIC, value=payload)
            except Exception as exc:
                logger.error("Failed to send metric for %s: %s", server["id"], exc)

        try:
            producer.flush()
        except Exception as exc:
            logger.error("Flush error: %s", exc)

        elapsed = time.time() - t
        sleep_time = max(0, PUBLISH_INTERVAL - elapsed)
        time.sleep(sleep_time)


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------
app = FastAPI(title="Metrics Producer", version="1.0.0")


@app.on_event("startup")
def startup_event():
    """Launch the background publishing thread when the app starts."""
    thread = threading.Thread(target=publishing_loop, daemon=True, name="publisher")
    thread.start()
    logger.info("Background publisher thread started.")


@app.get("/health")
def health_check():
    return {
        "status": "ok",
        "cycle": cycle_counter,
        "kafka_topic": KAFKA_TOPIC,
        "servers": [s["id"] for s in SERVERS],
    }


@app.get("/")
def root():
    return {
        "service": "metrics-producer",
        "description": "Publishes simulated infrastructure metrics to Kafka.",
        "endpoints": ["/health"],
    }
