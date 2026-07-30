CREATE TABLE IF NOT EXISTS metrics_raw (
    HOST TEXT NOT NULL,
    METRIC_KEY TEXT NOT NULL,
    METRIC_NAME TEXT NOT NULL,
    timestamp_unix BIGINT NOT NULL,
    VALUE DOUBLE PRECISION NOT NULL,
    INSERTED_AT TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (HOST,METRIC_KEY,timestamp_unix)
);

CREATE INDEX IF NOT EXISTS idx_metrics_raw_host_ts
    ON metrics_raw (host, timestamp_unix);


CREATE TABLE IF NOT EXISTS extraction_state(
    HOST TEXT                  NOT NULL,
    METRIC_KEY TEXT            NOT NULL,
    last_extracted_unix BIGINT NOT NULL,
    updated_at TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (HOST,METRIC_KEY)
    
);

CREATE TABLE IF NOT EXISTS metrics_clean (
    host            TEXT        NOT NULL,
    metric_key      TEXT        NOT NULL,
    metric_name     TEXT        NOT NULL,
    timestamp_unix  BIGINT      NOT NULL,
    value           DOUBLE PRECISION NOT NULL,
    is_valid        BOOLEAN     NOT NULL DEFAULT TRUE,
    host_session_id INTEGER     NOT NULL,
    computed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (host, metric_key, timestamp_unix)
);

CREATE INDEX  IF NOT EXISTS idx_metrics_clean_host_session 
    ON metrics_clean (host,host_session_id);

CREATE TABLE IF NOT EXISTS classifications (
    id                     SERIAL PRIMARY KEY,
    host                   TEXT       NOT NULL,
    host_session_id        INTEGER      NOT NULL,
    status                 TEXT       NOT NULL,
    reason                 TEXT,
    p95_cpu                DOUBLE PRECISION,
    p5_mem_available       DOUBLE PRECISION,
    p95_disk_pused         DOUBLE PRECISION,
    mean_load_avg1         DOUBLE PRECISION,
    n_points               INTEGER,
    n_points_full_session  INTEGER,
    start_time             BIGINT,
    end_time               BIGINT,
    computed_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
     
CREATE INDEX IF NOT EXISTS idx_classifications_host_computed
    ON classifications (host, computed_at DESC);

CREATE TABLE IF NOT EXISTS recommendations (
    id                          SERIAL PRIMARY KEY,
    classification_id           INTEGER NOT NULL REFERENCES classifications(id),
    recommended_action          TEXT,
    recommendation_explanation  TEXT,
    computed_at                 TIMESTAMPTZ NOT NULL DEFAULT now()
);    

CREATE TABLE IF NOT EXISTS forecasts (
    id SERIAL PRIMARY KEY, 
    host TEXT NOT NULL,
    forecast_status TEXT NOT NULL,
    predicted_risk_date DATE, 
    trend_slope DOUBLE PRECISION, 
    metric_name TEXT, 
    r_squared DOUBLE PRECISION,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
 
CREATE INDEX IF NOT EXISTS idx_forecasts_host_computed
    ON forecasts (host, computed_at DESC);


CREATE OR REPLACE VIEW latest_classification_per_host AS
SELECT DISTINCT ON (host) *
FROM classifications
ORDER BY host, computed_at DESC;    
