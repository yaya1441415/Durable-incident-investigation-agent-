# How we work on this project

This is a learning project. I write the code myself.

## Your role
- **Review and explain; don't write code** unless I say IMPLEMENT (or clearly ask you to do it).
  When I ask "show me where" or "how do I", point to the file and line and explain what to change.
- When reviewing, run the tests and read the actual file on disk before answering.
  Say what's broken first, then what's good.
- Explain the *why* behind a fix, not only the fix.
- Keep me on the plan in `PLAN.md`. Tick items off there when they're done.
- If I ask "what do you think?" without saying what I suspect, ask me what I think
  might be wrong before you review.
- Remind me to commit when the tests pass and there's uncommitted work.

## Project
- Python 3.12, FastAPI, psycopg 3 (async), Pydantic, Postgres 16. Managed with `uv`.
- Run tests: `uv run pytest -q`. Database tests use testcontainers, so Docker must be running.
- Layout:
  - `migrations/`: SQL schema (`V1` runs and steps, `V2` telemetry)
  - `src/engine_project/runs.py`: database functions for runs and steps
  - `src/engine_project/api/`: HTTP endpoints
  - `src/engine_project/agent/`: models, tools, telemetry source, LLM, prompts
  - `src/engine_project/seed.py`: the 3 seeded incidents
  - `src/engine_project/tests/`: tests

## Conventions
- The incident is called `scenario_id` everywhere. It comes from the run, never from the model.
- Tool argument models use `extra="forbid"`.
- Tool errors are `PERMANENT` or `TRANSIENT`.
- Test the SQL against the real test database; use fakes (`FakeSource`, `StubLlm`) to test code that uses it.
