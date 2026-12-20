CREATE TABLE agent_runs (
    id UUID PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    task TEXT NOT NULL, 
    System_prompt TEXT NOT NULL,
    context JSONB NOT NULL DEFAULT '{}',
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK (
        status in ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED')
    ),
    step_count INT NOT NULL DEFAULT 0,
    max_steps  INT NOT NULL DEFAULT 25,
    total_tokens INT NOT NULL DEFAULT 0,
    result TEXT,
    failure_reason TEXT,
    worker_id TEXT,
    lease_expires_at TIMESTAMPTZ,
    attempt INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    version INT NOT NULL DEFAULT 0
);


CREATE INDEX idx_runs_claimable ON agent_runs (created_at)
    WHERE status IN ('PENDING', 'RUNNING');

--- it does show which step the run is at, and it also saves what
--- happened in each step.
CREATE TABLE run_steps (
    id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    seq INT NOT NULL CHECK (seq >= 1),
    step_type VARCHAR(20) NOT NULL CHECK (
        step_type  IN ('LLM_CALL', 'TOOL_CALL', 'FINAL')
    ),
    status VARCHAR(20) NOT NULL DEFAULT 'STARTED' CHECK (
        status IN ('STARTED', 'COMPLETED', 'FAILED')
    ),
    input JSONB NOT NULL DEFAULT '{}',
    output JSONB,
    worker_id TEXT, -- see which worker wrote each step 
    error_type TEXT,
    error_message TEXT,
    prompt_tokens  INT,
    completion_tokens INT,
    latency_ms INT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    UNIQUE (run_id, seq)
);

