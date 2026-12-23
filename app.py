import io, json, os, queue, sqlite3, threading, time, itertools, heapq
import pandas as pd
from flask import Flask, request, jsonify

DB = os.getenv("FLOWFORGE_DB", "flowforge.db")
TIMEOUT = float(os.getenv("JOB_TIMEOUT", "30"))
app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 2_000_000
jobs_q, seq, lock = queue.PriorityQueue(), itertools.count(), threading.Lock()

def db(sql, args=()):
    con = sqlite3.connect(DB, timeout=10); con.row_factory = sqlite3.Row
    try:
        with con:
            cur = con.execute(sql, args)
            return [dict(r) for r in cur.fetchall()] if cur.description else cur.lastrowid
    finally:
        con.close()

db("CREATE TABLE IF NOT EXISTS workflows(id INTEGER PRIMARY KEY, name TEXT, tasks TEXT)")
db("""CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY, workflow_id INT, tasks TEXT,
 priority INT, status TEXT, log TEXT DEFAULT '', analysis TEXT DEFAULT '', approved_at TEXT, attempts INT DEFAULT 0)""")
db("UPDATE jobs SET status='failed', log=log||'Interrupted by server restart\n' WHERE status IN ('queued','running')")

def topo(tasks):
    """Kahn's algorithm with a min-heap: O((V+E) log V) time, O(V+E) space."""
    names = [t["name"] for t in tasks]
    if not names or len(set(names)) != len(names): raise ValueError("Task names must be present and unique")
    deg, nxt = {n: 0 for n in names}, {n: [] for n in names}
    for t in tasks:
        if t.get("type") not in ("ok", "sleep", "fail"): raise ValueError("Type must be ok, sleep or fail")
        for d in t.get("deps", []):
            if d not in deg: raise ValueError(f"Unknown dependency: {d}")
            nxt[d].append(t["name"]); deg[t["name"]] += 1
    ready, order = [n for n in names if not deg[n]], []
    heapq.heapify(ready)
    while ready:
        n = heapq.heappop(ready); order.append(n)
        for m in nxt[n]:
            deg[m] -= 1
            if not deg[m]: heapq.heappush(ready, m)
    if len(order) != len(names): raise ValueError("Dependencies contain a cycle")
    return order

def enqueue(jid, priority):  # lower number runs first; O(log n)
    jobs_q.put((priority, next(seq), jid))

def execute(jid):
    job = db("SELECT * FROM jobs WHERE id=?", (jid,))[0]
    def log(m): db("UPDATE jobs SET log=log||? WHERE id=?", (m + "\n", jid))
    db("UPDATE jobs SET status='running', attempts=attempts+1 WHERE id=?", (jid,))
    end, status = time.time() + TIMEOUT, "completed"
    try:
        tasks = json.loads(job["tasks"]); by = {t["name"]: t for t in tasks}
        for n in topo(tasks):
            log(f"Starting {n}")
            if by[n]["type"] == "sleep": time.sleep(2)
            if by[n]["type"] == "fail": raise RuntimeError(f"Task {n}: simulated connection error")
            if time.time() > end: raise TimeoutError("Job exceeded timeout")
            log(f"Finished {n}")
    except Exception as e:
        status = "failed"; log(f"ERROR {type(e).__name__}: {e}")
    db("UPDATE jobs SET status=? WHERE id=?", (status, jid))

def worker():
    while True:
        jid = jobs_q.get()[2]
        try: execute(jid)
        except Exception: app.logger.exception("worker error")
        finally: jobs_q.task_done()
for _ in range(3): threading.Thread(target=worker, daemon=True).start()

def diagnose(log):
    rules = [("timeout", "The job ran too long.", "Split slow tasks or raise JOB_TIMEOUT."),
             ("connection", "A connection failed.", "Check the service and network, then retry."),
             ("restart", "The server stopped mid-job.", "Retry the job.")]
    for key, cause, fix in rules:
        if key in log.lower(): return f"Likely cause: {cause} Suggested action: {fix}"
    return "Cause unclear. Read the last ERROR line in the log."

def err(msg, code=400): return jsonify(error=msg), code

@app.get("/")
def home(): return app.send_static_file("index.html")
@app.get("/health")
def health(): return {"status": "ok"}

@app.get("/api/state")
def state():
    return {"workflows": db("SELECT * FROM workflows"), "jobs": db("SELECT * FROM jobs ORDER BY id DESC LIMIT 50"),
            "counts": {r["status"]: r["n"] for r in db("SELECT status, COUNT(*) n FROM jobs GROUP BY status")}}

@app.post("/api/workflows")
@app.put("/api/workflows/<int:wid>")
def save(wid=None):
    b = request.get_json()
    try:
        name = b["name"].strip(); topo(b["tasks"])
        if not name: raise ValueError("Name is required")
    except (KeyError, TypeError, AttributeError, ValueError) as e:
        return err(str(e))
    if wid is None: wid = db("INSERT INTO workflows(name,tasks) VALUES(?,?)", (name, json.dumps(b["tasks"])))
    else: db("UPDATE workflows SET name=?, tasks=? WHERE id=?", (name, json.dumps(b["tasks"]), wid))
    return {"id": wid}

@app.delete("/api/workflows/<int:wid>")
def delete(wid):
    db("DELETE FROM workflows WHERE id=?", (wid,)); return {"ok": True}

@app.post("/api/workflows/<int:wid>/run")
def run(wid):
    p = (request.get_json() or {}).get("priority", 5)
    if not isinstance(p, int): return err("Priority must be an integer")
    with lock:  # blocks duplicate submissions
        w = db("SELECT * FROM workflows WHERE id=?", (wid,))
        if not w: return err("Workflow not found", 404)
        if db("SELECT 1 FROM jobs WHERE workflow_id=? AND status IN ('queued','running')", (wid,)):
            return err("This workflow is already queued or running", 409)
        jid = db("INSERT INTO jobs(workflow_id,tasks,priority,status) VALUES(?,?,?,'queued')", (wid, w[0]["tasks"], p))
        enqueue(jid, p)
    return {"job_id": jid}

@app.post("/api/jobs/<int:jid>/diagnose")
def analyse(jid):
    j = db("SELECT log FROM jobs WHERE id=? AND status='failed'", (jid,))
    if not j: return err("No failed job with that id", 404)
    text = diagnose(j[0]["log"]); db("UPDATE jobs SET analysis=? WHERE id=?", (text, jid))
    return {"analysis": text}

@app.post("/api/jobs/<int:jid>/retry")
def retry(jid):
    if (request.get_json() or {}).get("approved") is not True: return err("Approval required", 403)
    with lock:
        j = db("SELECT * FROM jobs WHERE id=? AND status='failed'", (jid,))
        if not j: return err("Only failed jobs can be retried", 409)
        db("UPDATE jobs SET status='queued', approved_at=datetime('now'), log=log||'Retry approved\n' WHERE id=?", (jid,))
        enqueue(jid, j[0]["priority"])
    return {"ok": True}

@app.post("/api/csv")
def csv():
    f = request.files.get("file")
    if not f: return err("Choose a CSV file")
    try: df = pd.read_csv(io.BytesIO(f.read()))
    except Exception: return err("Could not read that file as CSV")
    report = {"rows": len(df), "missing": int(df.isna().sum().sum()), "duplicates": int(df.duplicated().sum())}
    clean = df.dropna(how="all").drop_duplicates().copy()
    for c in clean.columns:
        if pd.api.types.is_numeric_dtype(clean[c]): clean[c] = clean[c].fillna(clean[c].median())
        else: clean[c] = clean[c].fillna("unknown")
    report.update(clean_rows=len(clean), still_missing=int(clean.isna().sum().sum()))
    return {"report": report, "preview": clean.head(5).to_html(index=False, escape=True), "csv": clean.to_csv(index=False)}

if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.getenv("PORT", "5000")))
