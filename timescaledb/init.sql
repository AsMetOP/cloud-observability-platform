-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ============================================================
-- Table: raw_metrics
-- Stores every raw metric event from each server
-- ============================================================
CREATE TABLE IF NOT EXISTS raw_metrics (
    time           TIMESTAMPTZ       NOT NULL DEFAULT NOW(),
    server_id      TEXT              NOT NULL,
    cpu_percent    DOUBLE PRECISION  NOT NULL,
    memory_percent DOUBLE PRECISION  NOT NULL,
    disk_percent   DOUBLE PRECISION  NOT NULL,
    network_mbps   DOUBLE PRECISION  NOT NULL
);

-- Convert to hypertable, chunked by 1 day
SELECT create_hypertable('raw_metrics', 'time', if_not_exists => TRUE);

-- Index for fast per-server queries
CREATE INDEX IF NOT EXISTS idx_raw_metrics_server_time
    ON raw_metrics (server_id, time DESC);

-- ============================================================
-- Table: aggregated_metrics
-- 5-minute windowed averages computed by Spark
-- ============================================================
CREATE TABLE IF NOT EXISTS aggregated_metrics (
    window_start   TIMESTAMPTZ       NOT NULL,
    window_end     TIMESTAMPTZ       NOT NULL,
    server_id      TEXT              NOT NULL,
    avg_cpu        DOUBLE PRECISION  NOT NULL,
    avg_memory     DOUBLE PRECISION  NOT NULL,
    avg_disk       DOUBLE PRECISION  NOT NULL,
    avg_network    DOUBLE PRECISION  NOT NULL
);

SELECT create_hypertable('aggregated_metrics', 'window_start', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_agg_metrics_server_time
    ON aggregated_metrics (server_id, window_start DESC);

-- ============================================================
-- Table: anomalies
-- Z-score anomaly events flagged by Spark
-- ============================================================
CREATE TABLE IF NOT EXISTS anomalies (
    id          SERIAL            PRIMARY KEY,
    time        TIMESTAMPTZ       NOT NULL DEFAULT NOW(),
    server_id   TEXT              NOT NULL,
    metric_name TEXT              NOT NULL,
    value       DOUBLE PRECISION  NOT NULL,
    z_score     DOUBLE PRECISION  NOT NULL,
    severity    TEXT              NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL'))
);

CREATE INDEX IF NOT EXISTS idx_anomalies_time
    ON anomalies (time DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_server
    ON anomalies (server_id, time DESC);

-- ============================================================
-- Seed Data — so the dashboard has something to show immediately
-- ============================================================
INSERT INTO raw_metrics (time, server_id, cpu_percent, memory_percent, disk_percent, network_mbps)
VALUES
    (NOW() - INTERVAL '4 minutes', 'server-01', 58.3, 71.2, 40.1, 45.6),
    (NOW() - INTERVAL '4 minutes', 'server-02', 43.7, 61.4, 35.3, 32.1),
    (NOW() - INTERVAL '4 minutes', 'server-03', 68.9, 74.8, 50.2, 88.7),
    (NOW() - INTERVAL '4 minutes', 'server-04', 54.2, 66.1, 45.8, 57.3),
    (NOW() - INTERVAL '4 minutes', 'server-05', 79.4, 84.3, 60.5, 112.4),
    (NOW() - INTERVAL '3 minutes', 'server-01', 61.1, 72.5, 40.2, 50.2),
    (NOW() - INTERVAL '3 minutes', 'server-02', 46.2, 62.0, 35.4, 28.9),
    (NOW() - INTERVAL '3 minutes', 'server-03', 71.3, 75.9, 50.3, 92.1),
    (NOW() - INTERVAL '3 minutes', 'server-04', 56.8, 67.4, 45.9, 61.0),
    (NOW() - INTERVAL '3 minutes', 'server-05', 82.1, 85.7, 60.6, 118.3),
    (NOW() - INTERVAL '2 minutes', 'server-01', 59.8, 70.9, 40.3, 47.8),
    (NOW() - INTERVAL '2 minutes', 'server-02', 44.5, 60.8, 35.5, 35.4),
    (NOW() - INTERVAL '2 minutes', 'server-03', 69.7, 76.2, 50.4, 85.3),
    (NOW() - INTERVAL '2 minutes', 'server-04', 55.3, 65.9, 46.0, 59.7),
    (NOW() - INTERVAL '2 minutes', 'server-05', 80.6, 84.9, 60.7, 115.1),
    (NOW() - INTERVAL '1 minute',  'server-01', 62.4, 73.1, 40.4, 52.3),
    (NOW() - INTERVAL '1 minute',  'server-02', 47.8, 63.2, 35.6, 30.7),
    (NOW() - INTERVAL '1 minute',  'server-03', 72.0, 77.1, 50.5, 94.6),
    (NOW() - INTERVAL '1 minute',  'server-04', 57.1, 68.0, 46.1, 63.2),
    (NOW() - INTERVAL '1 minute',  'server-05', 83.5, 86.2, 60.8, 121.7),
    (NOW(),                         'server-01', 60.5, 71.8, 40.5, 48.9),
    (NOW(),                         'server-02', 45.1, 61.5, 35.7, 33.2),
    (NOW(),                         'server-03', 70.4, 75.5, 50.6, 90.0),
    (NOW(),                         'server-04', 55.9, 66.7, 46.2, 60.5),
    (NOW(),                         'server-05', 81.2, 85.1, 60.9, 116.8);

-- Seed aggregated_metrics
INSERT INTO aggregated_metrics (window_start, window_end, server_id, avg_cpu, avg_memory, avg_disk, avg_network)
VALUES
    (NOW() - INTERVAL '10 minutes', NOW() - INTERVAL '5 minutes', 'server-01', 59.5, 71.4, 40.2, 48.7),
    (NOW() - INTERVAL '10 minutes', NOW() - INTERVAL '5 minutes', 'server-02', 44.8, 61.8, 35.5, 32.5),
    (NOW() - INTERVAL '10 minutes', NOW() - INTERVAL '5 minutes', 'server-03', 70.2, 75.5, 50.3, 89.2),
    (NOW() - INTERVAL '10 minutes', NOW() - INTERVAL '5 minutes', 'server-04', 55.8, 66.8, 45.9, 60.4),
    (NOW() - INTERVAL '10 minutes', NOW() - INTERVAL '5 minutes', 'server-05', 81.4, 85.0, 60.6, 116.3),
    (NOW() - INTERVAL '5 minutes',  NOW(),                         'server-01', 61.0, 72.1, 40.4, 49.8),
    (NOW() - INTERVAL '5 minutes',  NOW(),                         'server-02', 46.0, 62.1, 35.6, 31.8),
    (NOW() - INTERVAL '5 minutes',  NOW(),                         'server-03', 71.1, 76.2, 50.5, 90.5),
    (NOW() - INTERVAL '5 minutes',  NOW(),                         'server-04', 56.3, 67.0, 46.1, 61.1),
    (NOW() - INTERVAL '5 minutes',  NOW(),                         'server-05', 81.8, 85.3, 60.8, 117.5);

-- Seed anomalies
INSERT INTO anomalies (time, server_id, metric_name, value, z_score, severity)
VALUES
    (NOW() - INTERVAL '8 minutes', 'server-05', 'cpu_percent',    148.5, 3.82, 'CRITICAL'),
    (NOW() - INTERVAL '6 minutes', 'server-03', 'network_mbps',   245.7, 2.91, 'WARNING'),
    (NOW() - INTERVAL '4 minutes', 'server-01', 'memory_percent', 172.3, 3.10, 'CRITICAL'),
    (NOW() - INTERVAL '2 minutes', 'server-02', 'disk_percent',   87.5,  2.67, 'WARNING'),
    (NOW() - INTERVAL '1 minute',  'server-04', 'cpu_percent',    131.2, 2.55, 'WARNING');
