# Plan

An AI agent that investigates production incidents. A run is created through the
API; the agent uses tools to read the telemetry of a seeded incident (metrics,
logs, resource config) until it finds the root cause, then submits a diagnosis.

Each seeded incident stores its real `root_cause`, so the agent can be scored.

## Phase 1: one agent, end to end

**Goal:** create a run through the API, and an agent investigates a seeded
incident with a real model and reports the root cause.

### Done
- [x] API: create and read runs (`POST /api/runs`, `GET /api/runs/{id}`)
- [x] Telemetry tables and `PostgresTelemetrySource`
- [x] 3 seeded incidents: poison record, hot partition, silent drop
- [x] Tools: `list_metrics`, `get_metric`, `query_logs`, `describe_resource`
- [x] `ToolRegistry`: validates the model's arguments, runs the tool, turns errors into results
- [x] `StubLlm`: fake model for tests
- [x] Step and run functions: `insert_step`, `complete_step`, `fail_step`, `finish_run`, with guard tests
- [x] `submit_diagnosis` tool and `build_registry`

### To do
- [x] **Agent loop** (`agent/loop.py`, `run_agent`)
  - [x] Model call, then tool calls, then `TOOL` messages, until `submit_diagnosis` or `max_steps`
  - [x] Save a step for every model call and tool call (commit per step: the worker must use `autocommit=True`)
  - [x] If the model replies with text only, tell it to call `submit_diagnosis` and continue
  - [x] If the model call raises, fail the step and the run
  - [x] Tests: happy path, bad calls, `max_steps` reached, text-only reply, model error
- [x] **Size limit for `get_metric`**: `period_minutes` buckets (`date_bin`) and a 300-point limit
- [ ] **Real model adapter**: same `complete(messages, tools)` as `StubLlm`; API key in `config.py`
- [ ] **Worker** (simple version): claim a `PENDING` run (`FOR UPDATE SKIP LOCKED`),
      mark it `RUNNING`, build the registry for its `scenario_id`, call `run_agent`
- [ ] **End-to-end check**: run all 3 incidents and compare each diagnosis with `root_cause`
- [ ] **System prompt**: replace the one-line placeholder in `agent/prompts.py`
- [x] Update `step_count` and `total_tokens` on `agent_runs` (`add_usage`, after each model call)
- [x] `AgentRunRecord`: add `max_steps` and the other columns `fetch_run` returns
- [ ] README

## Phase 2: hardening

- [ ] Leases and crash recovery (`worker_id`, `lease_expires_at`, `attempt`, `max_attempts`)
- [ ] Retry `TRANSIENT` tool errors when the tool is `retry_safe`
- [ ] Cancel a run (`CANCELLED`)
- [ ] Optimistic locking with the `version` column
- [ ] API: `GET /api/runs/{id}/steps` and list all runs
- [ ] Detect repeated identical tool calls
- [ ] Evaluation script that scores every scenario
