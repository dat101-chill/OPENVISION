"""Start both consumers before the first HTTP event. Synthetic lab only."""
from contextlib import closing, ExitStack
import datetime as dt
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import time

from review_http_smoke import BASE, BIN, CANARY, ROOT, now, server, sha


def wait_for(predicate, seconds=6):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError("deadline reached while waiting for local workers")


def stop(child):
    if child.poll() is None:
        child.terminate()
    try:
        child.wait(timeout=4)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait(timeout=4)


def exercise(folder, report):
    db = folder / "vision.sqlite"
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("VISION_")}
    env.update(VISION_DEMO="1", VISION_SEMANTIC_REVIEW="1", VISION_DB_PATH=str(db), VISION_PORT="0")

    def rows(sql):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as c:
            return c.execute(sql).fetchall()

    with server(env, report["steps"]) as request, ExitStack() as stack:
        children = []
        for name, args in [("worker_loop", []), ("review_worker", ["--runtime", "stub"])]:
            child = subprocess.Popen([BIN / (name + ".exe"), *args, "--seconds", "8"],
                                     cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     creationflags=subprocess.CREATE_NO_WINDOW)
            stack.callback(stop, child)
            children.append(child)
            report["steps"].append([now().isoformat(), name, "started", child.pid])

        # Prove the initial rescan saw an empty DB, so it cannot cover a broken event path.
        wait_for(lambda: rows("SELECT backfill_done FROM review_config") == [(1,)])
        assert all(proc.poll() is None for proc in children)
        assert rows("SELECT count(*) FROM events") == [(0,)]
        event = dict(project_ref="demo-project", occurred_at=now().isoformat())
        goal = dict(event, source_id="demo-tasks", entity_id="goal-loop", event_id="goal-loop-1",
                    revision=1, payload=dict(kind="goal", deadline=(now()+dt.timedelta(hours=2)).isoformat(),
                                             note=CANARY + " installer", candidates=["installer"], required_artifact=None))
        failed = dict(event, source_id="demo-ci", entity_id="installer", event_id="fail-loop-43",
                      revision=43, payload=dict(kind="build", status="failed"))
        assert request("POST", "/v1/events", goal, 201)["fact"]["payload"]["note"] == ""
        request("POST", "/v1/events", failed, 201)
        request("POST", "/v1/events", failed)
        wait_for(lambda: rows("SELECT proof FROM semantic_results") == [("unknown",)])
        cards = request("GET", BASE)["entries"]
        assert len(cards) == 1 and cards[0]["verdict"] == "unverified"
        assert cards[0]["candidate"] == "installer" and not cards[0]["stale"]
        report["before_late_pass"] = cards[0]
        # A historical PASS below revision 43 changes recovery proof, not current build.
        late = dict(failed, event_id="late-loop-42", revision=42, payload=dict(kind="build", status="passed"))
        request("POST", "/v1/events", late, 201)
        old = request("GET", f"{BASE}/{cards[0]['id']}")
        assert old["stale"] and old["refs"] == [] and old["candidate"] is None
        wait_for(lambda: rows("SELECT count(*) FROM semantic_results") == [(2,)])
        fresh = request("GET", BASE)["entries"]
        assert len(fresh) == 2 and fresh[0]["stale"] and not fresh[1]["stale"]
        assert fresh[1]["verdict"] == "unverified"
        assert [(r["short_id"], r["revision"]) for r in fresh[1]["refs"]] == [("g1", 1), ("b1", 43)]
        report["after_late_pass"] = fresh
        assert rows("SELECT trigger_kind,status FROM semantic_reviews ORDER BY id") == [("event", "clarify")]*2
        assert rows("SELECT COUNT(DISTINCT facts_hash) FROM semantic_reviews") == [(2,)]
        assert rows("SELECT count(*) FROM worker_deadlines WHERE evaluated_at IS NOT NULL") == [(0,)]
        assert request("GET", "/v1/projects/P1/inbox")["entries"] == []
        for proc in children:
            output, _ = proc.communicate(timeout=12)
            assert proc.returncode == 0 and b"DEGRADED" not in output and CANARY.encode() not in output
            report["steps"].append([now().isoformat(), proc.pid, output.decode().splitlines()])
        for table in ("worker_incidents", "worker_outbox", "local_inbox"):
            assert rows(f"SELECT count(*) FROM {table}") == [(0,)]
        assert rows("SELECT count(*) FROM semantic_results") == [(2,)]
        assert rows("PRAGMA integrity_check") == [("ok",)] and rows("PRAGMA foreign_key_check") == []
        report.update(timer_checks=0, external_sends=0, alerts=0, inserted_events=3, model=False)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    tag = now().strftime("%Y%m%d-%H%M%SZ-") + secrets.token_hex(3)
    out = ROOT / "data" / "review-loop-smoke" / tag
    out.mkdir(parents=True)
    files = [Path(__file__), ROOT / "review_http_smoke.py",
             *(BIN / (n+".exe") for n in ("vision-backend", "worker_loop", "review_worker"))]
    report = dict(started=now().isoformat(), steps=[], result="FAIL", sha256={p.name: sha(p) for p in files})
    try:
        exercise(out, report)
        report["result"] = "PASS"
    finally:
        report["ended"] = now().isoformat()
        evidence = out / "result.json"
        evidence.write_text(json.dumps(report, indent=2), encoding="utf8")
        print(f"PHASE1A_LOOP={report['result']} EVIDENCE={evidence} SHA256={sha(evidence)}")
