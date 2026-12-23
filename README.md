# FlowForge
Runs multi-step workflows as background jobs and cleans CSV data.

## Run (Windows PowerShell, in this folder)
    py -m venv venv
    .\venv\Scripts\python -m pip install -r requirements.txt
    .\venv\Scripts\python app.py
Open http://127.0.0.1:5000

Test: `.\venv\Scripts\python -m pytest`

## Design
Browser -> Flask API -> SQLite; 3 worker threads read a priority queue.
- DSA: DAG, Kahn's topological sort, binary-heap priority queue.
- OS: threads, locking, producer and consumer.
- API: GET /health, GET /api/state, POST/PUT/DELETE /api/workflows, POST /api/workflows/{id}/run,
  POST /api/jobs/{id}/diagnose, POST /api/jobs/{id}/retry, POST /api/csv

## Limits
Local demo only: no login. Single process. Tasks are simulated (ok, sleep, fail). Timeout is checked between tasks.
