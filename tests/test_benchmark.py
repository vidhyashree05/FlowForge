import os
import sys
import tempfile

os.environ.setdefault(
    "FLOWFORGE_DB",
    os.path.join(tempfile.mkdtemp(), "benchmark.db")
)

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import app as ff

client = ff.app.test_client()


def create_workflow(name, tasks):
    return client.post(
        "/api/workflows",
        json={"name": name, "tasks": tasks}
    )


def wait_for_job(job_id):
    ff.jobs_q.join()
    jobs = client.get("/api/state").json["jobs"]
    return next(j for j in jobs if j["id"] == job_id)


def test_invalid_workflow_validation():
    cases = [
        [{"name": "a", "type": "unknown", "deps": []}],
        [{"name": "a", "type": "ok", "deps": ["missing"]}],
        [
            {"name": "a", "type": "ok", "deps": []},
            {"name": "a", "type": "ok", "deps": []}
        ],
        []
    ]

    for index, tasks in enumerate(cases):
        response = create_workflow(f"Invalid_{index}", tasks)
        assert response.status_code == 400


def test_topological_order():
    tasks = [
        {"name": "c", "type": "ok", "deps": ["b"]},
        {"name": "b", "type": "ok", "deps": ["a"]},
        {"name": "a", "type": "ok", "deps": []}
    ]

    assert ff.topo(tasks) == ["a", "b", "c"]


def test_multiple_jobs_execute():
    job_ids = []

    for index in range(3):
        response = create_workflow(
            f"Concurrent_{index}",
            [{"name": "wait", "type": "sleep", "deps": []}]
        )
        assert response.status_code == 200

        workflow_id = response.json["id"]
        run_response = client.post(
            f"/api/workflows/{workflow_id}/run",
            json={}
        )

        assert run_response.status_code == 200
        job_ids.append(run_response.json["job_id"])

    for job_id in job_ids:
        result = wait_for_job(job_id)
        assert result["status"] == "completed"
        assert result["attempts"] == 1


def test_timeout_handling(monkeypatch):
    monkeypatch.setattr(ff, "TIMEOUT", -1)

    response = create_workflow(
        "Timeout_Test",
        [{"name": "task", "type": "ok", "deps": []}]
    )
    assert response.status_code == 200

    workflow_id = response.json["id"]
    run_response = client.post(
        f"/api/workflows/{workflow_id}/run",
        json={}
    )

    job_id = run_response.json["job_id"]
    result = wait_for_job(job_id)

    assert result["status"] == "failed"
    assert "TimeoutError" in result["log"]


def test_api_edge_cases():
    assert client.post(
        "/api/workflows/999999/run",
        json={}
    ).status_code == 404

    assert client.post(
        "/api/workflows",
        json={"name": "Priority_Test",
              "tasks": [{"name": "a", "type": "ok", "deps": []}]}
    ).status_code == 200

    workflow_id = client.get("/api/state").json["workflows"][-1]["id"]

    assert client.post(
        f"/api/workflows/{workflow_id}/run",
        json={"priority": "high"}
    ).status_code == 400

    assert client.post("/api/csv").status_code == 400
