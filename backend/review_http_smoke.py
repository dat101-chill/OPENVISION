"""Phase 1A no-chat acceptance. Run only against fresh, synthetic loopback fixtures."""
import datetime as dt
import hashlib
import http.client
import json
import os
from pathlib import Path
import queue
import secrets
import sqlite3
import subprocess
import threading
from contextlib import closing, contextmanager

ROOT = Path(__file__).resolve().parent
BIN = ROOT / "target" / "debug"
BASE = "/v1/projects/P1/reviews"
CANARY = "lab-private-canary"


def now():
    return dt.datetime.now(dt.timezone.utc)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@contextmanager
def server(env, steps, *, on_ready=None):
    token = secrets.token_urlsafe(32)
    ingress = secrets.token_urlsafe(32)
    process = subprocess.Popen(
        [BIN / "vision-backend.exe"], cwd=ROOT, env=dict(env, VISION_API_TOKEN=token, VISION_INGRESS_TOKEN=ingress),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    try:
        ready = queue.Queue()
        reader = threading.Thread(target=lambda: ready.put(process.stdout.readline()), daemon=True)
        reader.start()
        line = ready.get(timeout=15).strip()
        assert line.startswith("VISION backend listening at http://127.0.0.1:"), "loopback listener"
        port = int(line.rsplit(":", 1)[1])
        if on_ready is not None:
            on_ready(port, token)
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)) as conn:
            def request(method, path, body=None, code=200, auth=True, adapter=None):
                headers = {"Content-Type": "application/json"}
                if adapter is None:
                    adapter = path == "/v1/events"
                if auth:
                    headers["Authorization"] = "Bearer " + (ingress if adapter else token)
                conn.request(method, path, json.dumps(body).encode() if body else None, headers)
                response = conn.getresponse()
                raw = response.read()
                steps.append([now().isoformat(), method, path, response.status,
                              ("ingress" if adapter else "owner") if auth else "anonymous"])
                assert response.status == code, (path, response.status, code)
                assert token.encode() not in raw and ingress.encode() not in raw
                if "/reviews" in path:
                    assert CANARY.encode() not in raw and b'"note"' not in raw
                return json.loads(raw)
            yield request
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        process.stdout.close()


def exercise(db, report):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("VISION_")}
    env.update(VISION_DEMO="1", VISION_PORT="0", VISION_DB_PATH=str(db), VISION_SEMANTIC_REVIEW="1")
    steps = report["steps"]

    def rows(sql):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            return con.execute(sql).fetchall()

    def run(binary, *args):
        worker = subprocess.run(
            [BIN / (binary + ".exe"), *args], cwd=ROOT, env=env, timeout=20,
            capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW,
        )
        steps.append([now().isoformat(), binary, *args, worker.returncode])
        assert worker.returncode == 0, binary
        assert CANARY.encode() not in worker.stdout + worker.stderr
        assert b"DEGRADED" not in worker.stdout + worker.stderr

    common = {"project_ref": "demo-project", "occurred_at": now().isoformat()}
    goal = dict(common, source_id="demo-tasks", event_id="goal-event", entity_id="submit",
                revision=1, payload={"kind": "goal", "candidates": ["installer"],
                                     "deadline": (now() + dt.timedelta(minutes=10)).isoformat(),
                                     "note": CANARY + " installer", "required_artifact": None})
    build = dict(common, source_id="demo-ci", event_id="build-event", entity_id="installer",
                 revision=43, payload={"kind": "build", "status": "failed"})
    with server(env, steps) as request:
        request("POST", "/v1/events", goal, 403, adapter=False)
        request("GET", BASE, code=403, adapter=True)
        request("GET", "/v1/projects/P1/state", code=403, adapter=True)
        request("POST", "/v1/events", goal, 201)
        request("POST", "/v1/events", build, 201)
        run("worker_drain")
        request("GET", BASE)
        report["db_version"] = rows("PRAGMA user_version")[0][0]
        assert report["db_version"] == 8
        assert rows("SELECT DISTINCT actor FROM audit_log") == [("demo-ingress",)]
        assert rows("SELECT subject_id,service_id FROM semantic_reviews") == [("demo-owner","demo-review-service")]
        assert rows("SELECT trigger_kind,status,generation FROM semantic_reviews") == [
            ("event", "pending", 0)
        ]
        assert rows("SELECT COUNT(*) FROM semantic_results") == [(0,)]
        assert rows("SELECT COUNT(*) FROM worker_deadlines WHERE evaluated_at IS NULL") == [(1,)]
        before = rows("SELECT * FROM events ORDER BY source_id")

    # Restart the API while the event-generated work is pending. No timer runs in this test.
    with server(env, steps) as request:
        run("review_worker", "--runtime", "stub")
        request("POST", "/v1/events", build, 200)
        run("worker_drain")
        run("review_worker", "--runtime", "stub")
        request("GET", BASE, code=401, auth=False)
        request("GET", "/v1/projects/P2/reviews", code=403)
        cards = request("GET", BASE)["entries"]
        assert len(cards) == 1
        card = request("GET", f"{BASE}/{cards[0]['id']}")
        assert card["status"] == "clarify" and card["verdict"] == "unverified"
        assert not card["stale"] and card["candidate"] == "installer"
        assert card["goal_id"] == "submit" and card["goal_revision"] == 1
        assert rows("SELECT * FROM events ORDER BY source_id") == before
        refs = {ref["short_id"]: ref for ref in card["refs"]}
        assert len(card["refs"]) == 2 and set(refs) == {"g1", "b1"}
        assert len(before) == 2
        for source, event, _, project, kind, entity, revision, occurred, observed, payload in before:
            ref = refs[{"goal": "g1", "build": "b1"}[kind]]
            assert project == "P1"
            assert (source, event, kind, entity, revision) == tuple(
                ref[k] for k in ("source_id", "event_id", "kind", "entity_id", "revision")
            )
            for key, stamp in (("occurred_at", occurred), ("observed_at", observed)):
                assert dt.datetime.fromisoformat(ref[key]) == dt.datetime.fromisoformat(stamp)
            assert hashlib.sha256(payload.encode()).hexdigest() == ref["payload_digest"]
        assert request("GET", "/v1/projects/P1/outbox")["entries"] == []
        assert request("GET", "/v1/projects/P1/inbox")["entries"] == []
        report["card"] = card

    assert rows("SELECT id,status FROM semantic_reviews") == [(card["id"], "clarify")]
    assert rows("SELECT COUNT(*) FROM review_request_ledger") == [(1,)]
    result = rows("""SELECT review_id,model,candidate,proof,reason,cited_refs
                     FROM semantic_results JOIN review_request_ledger
                     USING(review_id,fence,stage,request_id)""")
    assert len(result) == 1
    assert result[0][:5] == (
        card["id"], "stub", "installer", "unknown", "proposal_without_authoritative_mapping"
    )
    assert sorted(json.loads(result[0][5])) == ["b1", "g1"]
    assert rows("SELECT COUNT(*) FROM worker_deadlines WHERE evaluated_at IS NOT NULL") == [(0,)]
    assert rows("SELECT COUNT(*) FROM worker_incidents") == [(0,)]
    assert rows("SELECT COUNT(*) FROM worker_outbox") == [(0,)]
    assert rows("PRAGMA integrity_check") == [("ok",)] and not rows("PRAGMA foreign_key_check")
    report.update(results=result, incidents=0, outbox=0, timers_run=0, source_digest_match=True)


def main():
    if not __debug__:
        raise RuntimeError("Run without -O to keep all acceptance checks enabled")
    out = ROOT / "data" / "review-http-smoke" / (now().strftime("%Y%m%d-%H%M%SZ-") + secrets.token_hex(3))
    out.mkdir(parents=True)
    paths = [Path(__file__), *(BIN / (name + ".exe") for name in ("vision-backend", "worker_drain", "review_worker"))]
    report = {"result": "FAIL", "started": now().isoformat(), "steps": [],
              "sha256": {p.name: sha(p) if p.exists() else None for p in paths}}
    try:
        exercise(out / "vision.sqlite", report)
        report["result"] = "PASS"
    finally:
        report["ended"] = now().isoformat()
        evidence = out / "result.json"
        evidence.write_text(json.dumps(report, indent=2), encoding="utf8")
        print(f"PHASE1A_NO_CHAT={report['result']} EVIDENCE={evidence} SHA256={sha(evidence)}")


if __name__ == "__main__":
    main()
