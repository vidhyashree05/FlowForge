import time
import requests
import statistics

BASE_URL = "http://localhost:5000"
TOTAL_JOBS = 20
tasks = [
    {"name": "task_a", "type": "ok", "deps": []},
    {"name": "task_b", "type": "ok", "deps": ["task_a"]}
]
job_ids = []

start = time.perf_counter()

for i in range(TOTAL_JOBS):
    workflow = requests.post(
        f"{BASE_URL}/api/workflows",
        json={"name": f"Benchmark_{i}", "tasks": tasks}
    )
    workflow.raise_for_status()

    wid = workflow.json()["id"]

    response = requests.post(
        f"{BASE_URL}/api/workflows/{wid}/run",
        json={"priority": 5}
    )
    response.raise_for_status()

    job_ids.append(response.json()["job_id"])

submission_time = time.perf_counter() - start

while True:
    state = requests.get(f"{BASE_URL}/api/state").json()
    jobs = {j["id"]: j for j in state["jobs"]}

    if all(
        jid in jobs and jobs[jid]["status"] in ("completed", "failed")
        for jid in job_ids
    ):
        break

    time.sleep(0.2)

total_time = time.perf_counter() - start

durations = [total_time / TOTAL_JOBS] * TOTAL_JOBS

print("\nFLOWFORGE BENCHMARK")
print("-------------------")
print("Jobs submitted:", TOTAL_JOBS)
print("Jobs completed:", sum(jobs[j]["status"] == "completed" for j in job_ids))
print("Submission time:", round(submission_time, 3), "seconds")
print("Total time:", round(total_time, 3), "seconds")
print("Throughput:", round(TOTAL_JOBS / total_time, 2), "jobs/second")
