"""
dashboard/main.py

FastAPI backend that serves the real-time observability dashboard.
Queries TimescaleDB and exposes JSON APIs consumed by the frontend.
"""

import logging
import os
import time
from contextlib import contextmanager
from typing import Any

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from fastapi.requests import Request

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("dashboard")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
TS_HOST = os.getenv("TIMESCALE_HOST", "timescaledb")
TS_PORT = int(os.getenv("TIMESCALE_PORT", "5432"))
TS_DB = os.getenv("TIMESCALE_DB", "observability")
TS_USER = os.getenv("TIMESCALE_USER", "admin")
TS_PASSWORD = os.getenv("TIMESCALE_PASSWORD", "admin123")

# Cost constants
CPU_COST_PER_HOUR = 0.048   # $ per 1% CPU per hour
MEM_COST_PER_GB_HOUR = 0.006  # $ per 1% memory per hour (treating % as proxy for GB-fraction)

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def wait_for_db(max_retries: int = 30, delay: int = 5):
    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(
                host=TS_HOST, port=TS_PORT, dbname=TS_DB,
                user=TS_USER, password=TS_PASSWORD,
            )
            conn.close()
            logger.info("TimescaleDB is ready.")
            return
        except Exception as exc:
            logger.warning(
                "DB not ready (attempt %d/%d): %s. Retrying in %ds…",
                attempt, max_retries, exc, delay,
            )
            time.sleep(delay)
    raise RuntimeError("Could not connect to TimescaleDB")


@contextmanager
def get_conn():
    conn = psycopg2.connect(
        host=TS_HOST, port=TS_PORT, dbname=TS_DB,
        user=TS_USER, password=TS_PASSWORD,
        cursor_factory=psycopg2.extras.RealDictCursor,
    )
    try:
        yield conn
    finally:
        conn.close()


def query_db(sql: str, params: tuple = ()) -> list[dict]:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]


# ---------------------------------------------------------------------------
# App init
# ---------------------------------------------------------------------------
templates = Jinja2Templates(directory="templates")

app = FastAPI(title="Cloud Observability Dashboard", version="1.0.0")


@app.on_event("startup")
def startup():
    wait_for_db()


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/api/current")
def current_metrics() -> list[dict]:
    """
    Latest metric snapshot for each server.
    Uses DISTINCT ON to grab the most recent row per server.
    """
    sql = """
        SELECT DISTINCT ON (server_id)
            server_id,
            time,
            cpu_percent,
            memory_percent,
            disk_percent,
            network_mbps
        FROM raw_metrics
        ORDER BY server_id, time DESC
    """
    try:
        rows = query_db(sql)
        # Convert datetime objects to ISO strings for JSON serialisation
        for row in rows:
            if row.get("time"):
                row["time"] = row["time"].isoformat()
        return rows
    except Exception as exc:
        logger.error("/api/current error: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/history")
def metric_history(minutes: int = Query(default=30, ge=1, le=1440)) -> list[dict]:
    """
    Raw metrics for all servers for the last `minutes` minutes.
    Returns rows ordered by time ascending for chart rendering.
    """
    sql = """
        SELECT
            server_id,
            time,
            cpu_percent,
            memory_percent,
            disk_percent,
            network_mbps
        FROM raw_metrics
        WHERE time >= NOW() - INTERVAL '%s minutes'
        ORDER BY time ASC
    """
    try:
        rows = query_db(sql, (minutes,))
        for row in rows:
            if row.get("time"):
                row["time"] = row["time"].isoformat()
        return rows
    except Exception as exc:
        logger.error("/api/history error: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/anomalies")
def anomalies(limit: int = Query(default=20, ge=1, le=200)) -> list[dict]:
    """
    Most recent anomaly events.
    """
    sql = """
        SELECT
            id,
            time,
            server_id,
            metric_name,
            value,
            z_score,
            severity
        FROM anomalies
        ORDER BY time DESC
        LIMIT %s
    """
    try:
        rows = query_db(sql, (limit,))
        for row in rows:
            if row.get("time"):
                row["time"] = row["time"].isoformat()
        return rows
    except Exception as exc:
        logger.error("/api/anomalies error: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/cost")
def cost_estimate() -> dict[str, Any]:
    """
    Estimated hourly cost per server based on average CPU and memory
    over the past 60 minutes.
    Formula:
        cost = (avg_cpu * CPU_COST_PER_HOUR) + (avg_memory * MEM_COST_PER_GB_HOUR)
    """
    sql = """
        SELECT
            server_id,
            AVG(cpu_percent)    AS avg_cpu,
            AVG(memory_percent) AS avg_memory
        FROM raw_metrics
        WHERE time >= NOW() - INTERVAL '60 minutes'
        GROUP BY server_id
        ORDER BY server_id
    """
    try:
        rows = query_db(sql)
        results = []
        total = 0.0
        for row in rows:
            avg_cpu = float(row["avg_cpu"] or 0)
            avg_mem = float(row["avg_memory"] or 0)
            cost = round(avg_cpu * CPU_COST_PER_HOUR + avg_mem * MEM_COST_PER_GB_HOUR, 4)
            total += cost
            results.append({
                "server_id": row["server_id"],
                "avg_cpu": round(avg_cpu, 2),
                "avg_memory": round(avg_mem, 2),
                "estimated_hourly_cost": cost,
            })
        return {
            "servers": results,
            "total_hourly_cost": round(total, 4),
            "currency": "USD",
            "note": f"CPU @ ${CPU_COST_PER_HOUR}/unit/hr  |  Memory @ ${MEM_COST_PER_GB_HOUR}/unit/hr",
        }
    except Exception as exc:
        logger.error("/api/cost error: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/health")
def health():
    try:
        query_db("SELECT 1")
        return {"status": "ok", "db": "connected"}
    except Exception as exc:
        return {"status": "degraded", "db": str(exc)}
