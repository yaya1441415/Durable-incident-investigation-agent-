import pytest
from typing import Generator
from fastapi.testclient import TestClient
from engine_project.main import app 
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
    assert body2["task"] == task
    assert body2["system_prompt"] == system_prompt
    assert body2["context"] == {"scenario_id": scenario_id}
