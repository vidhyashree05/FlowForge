import io, os, sys, tempfile
os.environ["FLOWFORGE_DB"] = os.path.join(tempfile.mkdtemp(), "t.db")
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import app as ff
c = ff.app.test_client()

def make(kind):
    return c.post("/api/workflows", json={"name": kind, "tasks": [{"name": "a", "type": kind, "deps": []}]}).json["id"]
def run(w): return c.post(f"/api/workflows/{w}/run", json={})
def job(jid):
    ff.jobs_q.join(); return next(j for j in c.get("/api/state").json["jobs"] if j["id"] == jid)

def test_run_fail_retry():
    assert job(run(make("ok")).json["job_id"])["status"] == "completed"
    bad = run(make("fail")).json["job_id"]
    assert job(bad)["status"] == "failed"
    assert "connection" in c.post(f"/api/jobs/{bad}/diagnose").json["analysis"]
    assert c.post(f"/api/jobs/{bad}/retry", json={}).status_code == 403
    assert c.post(f"/api/jobs/{bad}/retry", json={"approved": True}).status_code == 200
    assert job(bad)["attempts"] == 2

def test_cycle_and_duplicate():
    r = c.post("/api/workflows", json={"name": "x", "tasks": [{"name": "a", "type": "ok", "deps": ["a"]}]})
    assert r.status_code == 400
    w = make("sleep")
    assert run(w).status_code == 200 and run(w).status_code == 409
    ff.jobs_q.join()

def test_csv():
    data = open("sample_data/sales.csv", "rb").read()
    r = c.post("/api/csv", data={"file": (io.BytesIO(data), "s.csv")}).json["report"]
    assert (r["missing"], r["duplicates"], r["still_missing"]) == (2, 1, 0)
