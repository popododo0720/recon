-- Table for generic metrics
CREATE TABLE IF NOT EXISTS metrics (
    time TIMESTAMPTZ NOT NULL DEFAULT DATE_TRUNC('second', NOW()),
    agent_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    value DOUBLE PRECISION
);
SELECT create_hypertable('metrics', 'time', if_not_exists => TRUE);

-- Indexes for generic metrics
CREATE INDEX IF NOT EXISTS idx_metrics_time_agent_name ON metrics (time DESC, agent_id, metric_name);

-- Table for labeled metrics (MetricSeries)
CREATE TABLE IF NOT EXISTS labeled_metrics (
    time TIMESTAMPTZ NOT NULL DEFAULT DATE_TRUNC('second', NOW()),
    agent_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    label TEXT NOT NULL,
    value DOUBLE PRECISION
);
SELECT create_hypertable('labeled_metrics', 'time', if_not_exists => TRUE);

-- Indexes for labeled metrics
CREATE INDEX IF NOT EXISTS idx_labeled_metrics_time_agent_name_label ON labeled_metrics (time DESC, agent_id, metric_name, label);

-- Table for agent connection status
CREATE TABLE IF NOT EXISTS agents (
    agent_id TEXT PRIMARY KEY,
    ip_address TEXT NOT NULL,
    hostname TEXT NOT NULL,
    group_id INTEGER NOT NULL DEFAULT 0,
    is_connected BOOLEAN NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT DATE_TRUNC('second', NOW())
);