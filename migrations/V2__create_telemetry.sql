---what the agents will investigate

CREATE TABLE scenarios(
    id TEXT PRIMARY KEY,     
    title TEXT,
    symptom TEXT NOT NULL,
    root_cause TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL
);

CREATE TABLE metrics (
    id  BIGSERIAL PRIMARY KEY,      
    scenario_id TEXT NOT NULL REFERENCES scenarios(id),
    name   TEXT NOT NULL,
    dimension VARCHAR(25),  --which part of the system the data belongs to
    ts TIMESTAMPTZ NOT NULL, --- when the datapoint was measured
    value DOUBLE PRECISION NOT NULL
);

CREATE TABLE log_events(
    id BIGSERIAL PRIMARY KEY,   
    scenario_id TEXT NOT NULL REFERENCES scenarios(id),
    ts TIMESTAMPTZ NOT NULL,
    source VARCHAR(30),
    level VARCHAR(30) NOT NULL,
    message TEXT NOT NULL,
    fields  JSONB
);

CREATE TABLE resources(
    id BIGSERIAL PRIMARY KEY,  
    scenario_id TEXT NOT NULL REFERENCES scenarios(id),
    resource_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    config JSONB NOT NULL DEFAULT '{}',
    UNIQUE (scenario_id, resource_id)
);

CREATE INDEX idx_metrics_lookup ON metrics (scenario_id, name, ts);
CREATE INDEX idx_logs_lookup    ON log_events (scenario_id, ts); 