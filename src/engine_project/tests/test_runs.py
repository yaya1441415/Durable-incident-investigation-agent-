import pytest
from typing import Generator
from fastapi.testclient import TestClient
from engine_project.agent.prompts import system_prompt  



def test_create_then_read(client):
    task = "latency is very high."
    scenario_id = "kinesis-poison-record"

    response1 = client.post('/api/runs', json = {"task":task, "scenario_id": scenario_id})
    
    assert response1.status_code == 201
    body1 = response1.json()
    assert "id" in body1
    run_id = body1["id"]         
    response2 = client.get(f"/api/runs/{run_id}")
    assert response2.status_code == 200
    body2 = response2.json()
    assert body2["id"] == run_id
    assert body2["task"].startswith(task)
    assert body2["system_prompt"] == system_prompt
    assert body2["context"] == {"scenario_id": scenario_id}


def test_create_adds_incident_window_to_task(client):
    response = client.post('/api/runs', json={"task": "records missing",
                                              "scenario_id": "kinesis-poison-record"})
    run = client.get(f"/api/runs/{response.json()['id']}").json()

    # The poison-record window in seed.py is 13:00 to 16:00 on 2026-03-10.
    assert "Incident window: 2026-03-10T13:00:00+00:00 to 2026-03-10T16:00:00+00:00" in run["task"]


def test_create_unknown_scenario_returns_404(client):
    response = client.post('/api/runs', json={"task": "t", "scenario_id": "no-such-scenario"})

    assert response.status_code == 404
    assert response.json()["detail"] == "Unknown scenario"
