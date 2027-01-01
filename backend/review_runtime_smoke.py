"""Phase 2A. Real loopback API and workers, always a fresh synthetic database.

The fake child tests RPC plumbing only. Only the Rust broker can start Qwen.
"""
import argparse
from contextlib import closing, ExitStack
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import time

from review_http_smoke import BASE, BIN, CANARY, ROOT, now, server, sha
from review_loop_smoke import stop, wait_for
import review_runtime_eval as evaluation

INBOX = "/v1/projects/P1/inbox"
OUTBOX = "/v1/projects/P1/outbox"


class Blocked(Exception):
    """A live guard deferred this lease. Do not poll until resources change."""


def build(artifact, rev, status):
    return dict(source_id="demo-ci", project_ref="demo-project", event_id=f"{artifact}-{rev}",
                entity_id=artifact, revision=rev, occurred_at=now().isoformat(),
                payload=dict(kind="build", status=status))


def goal(name, note, candidates, required=None, deadline=None):
    return dict(source_id="demo-tasks", project_ref="demo-project", event_id=f"{name}-1",
                entity_id=name, revision=1, occurred_at=now().isoformat(),
                payload=dict(kind="goal", candidates=candidates, required_artifact=required,
                             note=note, deadline=(deadline or now()+dt.timedelta(hours=2)).isoformat()))


def submit(request, *events, replay=False):
    for event in events:
        reply = request("POST", "/v1/events", event, 200 if replay else 201)
        assert reply["inserted"] is not replay
        assert not reply["fact"]["payload"].get("note")


class Lab:
    def __init__(self, folder, report):
        self.db = folder / "vision.sqlite"
        self.report = report
        self.runtime = report["runtime"]
        # No inherited credentials, DB paths, flags or arbitrary runtime settings.
        allowed = {"SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "TEMP", "TMP", "PATH", "PATHEXT",
                   "LOCALAPPDATA", "USERPROFILE", "COMSPEC", "PROGRAMDATA", "PROGRAMFILES"}
        self.env = {k: v for k, v in os.environ.items() if k.upper() in allowed}
        self.env.update(VISION_DEMO="1", VISION_SEMANTIC_REVIEW="1", VISION_PORT="0",
                        VISION_DB_PATH=str(self.db))
        if self.runtime != "stub":
            self.env["VISION_REVIEW_RUNTIME"] = self.runtime
        if self.runtime == "live-4b":
            self.env["VISION_REVIEW_LIVE_4B"] = os.environ["VISION_REVIEW_LIVE_4B"]

    def rows(self, sql, *params):
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as c:
            return c.execute(sql, params).fetchall()

    def api(self):
        return server(self.env, self.report["steps"])

    def run(self, name, *args):
        child = subprocess.run([BIN / (name + ".exe"), *args], cwd=ROOT, env=self.env,
                               timeout=85, capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW)
        return self.checked_output(name, child.returncode, child.stdout + child.stderr)

    def checked_output(self, name, code, output):
        self.report["steps"].append([now().isoformat(), name, "exit", code])
        assert CANARY.encode() not in output and b"DEGRADED" not in output
        assert code == 0, (name, code)
        return [json.loads(line) for line in output.splitlines() if line.startswith(b"{")]

    def background(self, request, events):
        # Both consumers must already be polling when the first reviewable input arrives.
        with ExitStack() as stack:
            children = {}
            for name, args in [("worker_loop", []), ("review_worker", ["--runtime", self.runtime])]:
                child = subprocess.Popen([BIN / (name + ".exe"), *args, "--seconds", "3"],
                                         cwd=ROOT, env=self.env, stdout=subprocess.PIPE,
                                         stderr=subprocess.STDOUT, creationflags=subprocess.CREATE_NO_WINDOW)
                stack.callback(child.stdout.close)
                stack.callback(stop, child)
                children[name] = child
                self.report["steps"].append([now().isoformat(), name, "started", child.pid])
            wait_for(lambda: self.rows("SELECT backfill_done FROM review_config") == [(1,)])
            assert all(p.poll() is None for p in children.values())
            assert not self.rows("SELECT 1 FROM semantic_reviews")
            submit(request, *events)
            for name, child in children.items():
                output, _ = child.communicate(timeout=85)
                frames = self.checked_output(name, child.returncode, output)
                if name == "review_worker":
                    return frames

    def review(self, request, name, candidates, frames=None):
        [(rid, snapshot, job, event)] = self.rows("""
            SELECT r.id, r.snapshot_hash, j.id, j.event_id FROM semantic_reviews r
            JOIN evaluation_jobs j ON r.origin_job_id=j.id WHERE r.goal_id=?
            AND j.status='succeeded' AND r.generation=0 AND r.trigger_kind='event'
            ORDER BY r.id DESC LIMIT 1""", name)
        trace = dict(goal_id=name, origin_event=event, origin_job=job, review_id=rid, snapshot=snapshot)
        self.report["reviews"].append(trace)
        if frames is None:
            frames = self.run("review_worker", "--runtime", self.runtime)
        if self.runtime == "stub":
            assert frames == []
        else:
            [frame] = frames
            assert frame["runtime"] == self.runtime and frame["review_id"] == rid
            assert frame["request_id"] == f"review-{rid}-fast-1"
            assert frame["raw_selected"] in [[], *([c] for c in candidates)]
            assert frame["outcome"] in {"committed", "resource_wait", "timeout", "quarantined",
                                         "crash", "stale", "context_too_large"}
            assert type(frame["verified_exit"]) is bool
            assert type(frame["verifier_rejected"]) is bool
            metrics = ("load_ms", "infer_ms", "stop_ms", "prompt_tokens", "completion_tokens",
                       "ram_free_mib", "vram_free_mib", "min_ram_mib", "min_vram_mib", "max_gpu_temp_c",
                       "adapter_pid", "model_pid", "inference_calls", "inference_attempts")
            assert all(type(frame[k]) is int and frame[k] >= 0 for k in metrics)
            trace["rpc"] = {k: frame[k] for k in (*metrics, "runtime", "review_id", "request_id",
                                                  "raw_selected", "outcome", "verified_exit", "verifier_rejected")}
            if frame["outcome"] == "resource_wait" and self.runtime == "live-4b":
                assert self.rows("SELECT status,deferrals,failures FROM semantic_reviews WHERE id=?", rid) == [
                    ("pending", 1, 0)]
                assert not self.rows("SELECT 1 FROM semantic_results WHERE review_id=?", rid)
                raise Blocked("resource_wait")
            assert frame["outcome"] == "committed" and frame["verified_exit"] is True
            assert frame["adapter_pid"] > 0 and frame["model_pid"] > 0
            if self.runtime == "live-4b":
                assert frame["inference_calls"] == 1 and frame["infer_ms"] > 0
        [result] = self.rows("""
            SELECT model,quant,request_id,proof,candidate,reason,elapsed_ms,prompt_hash
              FROM semantic_results JOIN review_request_ledger USING(review_id,stage,request_id,fence)
             WHERE review_id=? AND stage='fast' AND fence=1""", rid)
        model, quant, request_id, proof, candidate, reason, elapsed, prompt_hash = result
        assert (model, quant) == {"stub": ("stub", "none"), "fake": ("fake-v2", "none"),
                                 "live-4b": ("Qwen3-VL-4B-Instruct", "Q4_K_M")}[self.runtime]
        assert request_id == f"review-{rid}-fast-1" and proof == "unknown"
        assert elapsed >= 0 and len(prompt_hash) == 64
        audit = self.rows("""SELECT to_status,version FROM workflow_audit
            WHERE object_id=? AND object_kind='review' ORDER BY id""", rid)
        assert audit == [("pending", 1), ("running", 2), ("clarify", 3)]
        card = request("GET", f"{BASE}/{rid}")
        assert card["status"] == "clarify" and not card["stale"] and card["goal_id"] == name
        assert card["reason"] == reason and card["candidate"] == candidate
        assert card["verdict"] == ("unverified" if candidate else "clarify")
        assert any(r["short_id"] == "g1" and r["entity_id"] == name for r in card["refs"])
        if candidate:
            assert any(r["kind"] == "build" and r["entity_id"] == candidate for r in card["refs"])
        for ref in card["refs"]:
            [(entity, revision, payload)] = self.rows(
                "SELECT entity_id,revision,payload FROM events WHERE source_id=? AND event_id=?",
                ref["source_id"], ref["event_id"])
            assert (entity, revision) == (ref["entity_id"], ref["revision"])
            assert hashlib.sha256(payload.encode()).hexdigest() == ref["payload_digest"]
        [(observed,)] = self.rows("""SELECT observed_at FROM events JOIN evaluation_jobs
                                    USING(source_id,event_id) WHERE id=?""", job)
        delta = dt.datetime.fromisoformat(card["verified_at"]) - dt.datetime.fromisoformat(observed)
        assert delta.total_seconds() >= 0
        trace.update(model=model, quant=quant, prompt_hash=prompt_hash, request_id=request_id,
                     elapsed_ms=elapsed, proof=proof, audit=audit, card=card,
                     event_to_verified_ms=round(delta.total_seconds()*1000, 2))
        return card


def twins(lab, request, fixtures, lead_wait=False):
    # One explicit goal resolves, one remains blocked. No review worker is running.
    due = now() + dt.timedelta(seconds=3 if lead_wait else -240)
    for name, note, history in fixtures:
        target = name + "-installer"
        g = goal(name, note, [target], target, due + dt.timedelta(minutes=20))
        builds = [build(target, rev, status) for rev, status in history]
        submit(request, g, *builds)
        submit(request, builds[0], replay=True)
    if lead_wait:
        lab.run("worker_drain")
        assert now() < due and not request("GET", OUTBOX)["entries"]
        time.sleep(max(0, (due-now()).total_seconds()) + .1)
    lab.run("worker_loop", "--seconds", "1")
    [alert] = request("GET", OUTBOX)["entries"]
    [inbox] = request("GET", INBOX)["entries"]
    card = request("GET", f"{OUTBOX}/{alert['id']}/card")
    assert alert["kind"] == inbox["published_kind"] == "alert" and card["state"] == "active"
    [failed] = card["evidence"]["builds"]
    name, _, history = fixtures[0]
    rev = max(revision for revision, _ in history)
    assert card["goal_id"] == inbox["goal_id"] == name
    assert failed["entity_id"] == name + "-installer" and failed["revision"] == rev
    assert failed["payload"]["status"] == "failed"
    assert not lab.rows("SELECT 1 FROM semantic_reviews")
    assert not lab.rows("SELECT 1 FROM review_request_ledger")
    lab.report["deterministic"] = dict(alert=name, quiet=fixtures[1][0], revision=rev,
                                        published_at=inbox["published_at"], due_at=due.isoformat(),
                                        review_requests=0)
    if lead_wait:
        submit(request, build(failed["entity_id"], rev+1, "passed"))
        lab.run("worker_loop", "--seconds", "1")
        [updated] = request("GET", INBOX)["entries"]
        assert updated["incident_id"] == inbox["incident_id"] and updated["published_kind"] == "resolved"
        assert [r["kind"] for r in request("GET", OUTBOX)["entries"]] == ["alert", "resolved"]
        lab.report["deterministic"]["resolved_on_same_card"] = True


def m1(lab):
    clear = goal("submit", CANARY + " Bản bắt buộc bàn giao là installer cho hội đồng.",
                 ["installer", "rehearsal"])
    failed = build("installer", 43, "failed")
    candidates = clear["payload"]["candidates"]
    with lab.api() as request:
        twins(lab, request, [
            ("blocked", "Bản hội đồng.", [(42, "failed"), (43, "failed")]),
            ("recovered", "Bản hội đồng.", [(42, "failed"), (43, "passed")]),
        ], lead_wait=True)
        frames = lab.background(request, [clear, failed, build("rehearsal", 43, "passed")])
        card = lab.review(request, "submit", candidates, frames)
        lab.report["clear_link_correct"] = card["candidate"] == "installer"
        assert card["candidate"] == "installer" or (lab.runtime == "live-4b" and card["candidate"] is None)
    with lab.api() as request:
        submit(request, clear, failed, replay=True)
        lab.run("worker_drain")
        assert lab.run("review_worker", "--runtime", lab.runtime) == []
        [replayed] = request("GET", BASE)["entries"]
        assert replayed["id"] == card["id"] and replayed["candidate"] == card["candidate"]
        assert lab.rows("SELECT review_id FROM semantic_results") == [(card["id"],)]
        assert lab.rows("SELECT review_id FROM review_request_ledger") == [(card["id"],)]
        lab.report["replay"] = "PASS"
        submit(request, build("installer", 42, "passed"))
        old = request("GET", f"{BASE}/{card['id']}")
        assert old["stale"] and not old["refs"] and old["candidate"] is None
        lab.run("worker_drain")
        latest = lab.review(request, "submit", candidates)
        assert latest["id"] != old["id"]
        assert lab.rows("SELECT COUNT(DISTINCT snapshot_hash) FROM semantic_reviews") == [(2,)]
        assert lab.rows("""SELECT revision FROM events WHERE entity_id='installer'
                           ORDER BY revision DESC""") == [(43,), (42,)]
        if latest["candidate"]:
            assert latest["candidate"] == "installer"
            assert any(r["entity_id"] == "installer" and r["revision"] == 43 for r in latest["refs"])
        lab.report["stale_card"] = old
        ambiguous = goal("unclear", "Cả hai bản đều đang tham khảo, chưa chọn bản cần giao.",
                         ["video", "web"])
        submit(request, ambiguous, build("video", 1, "failed"), build("web", 1, "failed"))
        lab.run("worker_drain")
        card = lab.review(request, "unclear", ambiguous["payload"]["candidates"])
        assert card["candidate"] is None and card["verdict"] == "clarify"
        assert len(request("GET", BASE)["entries"]) == 3


def frozen(lab):
    controls, contexts = evaluation.inputs(lab.report)
    with lab.api() as request:
        twins(lab, request, controls)
        missing = contexts[evaluation.MISSING]
        submit(request, goal(missing["goal_id"], missing["note"], missing["candidates"]),
               build(missing["candidates"][0], 1, "failed"))
        lab.run("worker_drain")
        assert lab.rows("SELECT 1 FROM workflow_audit WHERE reason_code='missing_build'")
        assert not lab.rows("SELECT 1 FROM semantic_reviews")
        lab.report["missing_build"] = dict(case=evaluation.MISSING, review_requests=0)
        for key in evaluation.SAMPLE:
            c = contexts[key]
            event = goal(c["goal_id"], c["note"], c["candidates"])
            submit(request, event, *(build(a, 1, "failed") for a in c["candidates"]))
            lab.run("worker_drain")
            lab.review(request, c["goal_id"], c["candidates"])
            lab.report["reviews"][-1]["case"] = key
        assert len(request("GET", BASE)["entries"]) == len(evaluation.SAMPLE)
        assert len(request("GET", OUTBOX)["entries"]) == 1
    evaluation.score(lab.report)


def live_memory(frames):
    """Use the existing Win32 structure. Whole-host samples include unrelated workloads."""
    import ctypes
    import sys
    sys.path.insert(0, str(ROOT.parent / "core"))
    try:
        from run_local import Mem
    finally:
        sys.path.pop(0)
    stats = Mem()
    stats.length = ctypes.sizeof(stats)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stats)):
        raise OSError("cannot measure physical RAM")
    smi = Path(os.environ["SYSTEMROOT"]) / "System32" / "nvidia-smi.exe"
    vram = subprocess.check_output([smi, "-i", "0", "--query-gpu=memory.total",
                                    "--format=csv,noheader,nounits"], text=True, timeout=4,
                                   creationflags=subprocess.CREATE_NO_WINDOW)
    totals = dict(ram=stats.total//1048576, vram=int(vram.strip()))
    result = {}
    for kind, total in totals.items():
        minimum = min(r[f"min_{kind}_mib"] for r in frames)
        assert 0 < minimum <= total
        change = max(r[f"{kind}_free_mib"] - r[f"min_{kind}_mib"] for r in frames)
        result[kind] = dict(total=total, min_free=minimum, peak_used_sampled=total-minimum,
                            max_free_drop=change)
    return result


def summarize(report):
    traces = report["reviews"]
    report["event_to_verified_ms"] = evaluation.timing(
        t["event_to_verified_ms"] for t in traces if "card" in t)
    frames = [t["rpc"] for t in traces if "rpc" in t]
    report["rpc_attempts"] = len(frames)
    if report["runtime"] == "live-4b":
        report["live_inference_calls"] = sum(r["inference_calls"] for r in frames)
        report["live_rpc_attempts"] = sum(r["inference_attempts"] for r in frames)
        report["live_inference_count_definition"] = "typed proposals received; failed attempts may have reached generation"
        ok = [r for r in frames if r["outcome"] == "committed"]
        report["timing_ms"] = {k: evaluation.timing(r[k] for r in ok)
                               for k in ("load_ms", "infer_ms", "stop_ms")}
        report.update(warm_reuse="NOT RUN (one model process per lease)", ttft="NOT RUN (non-streaming)")
        if ok:
            try:
                report["sampled_host_mib"] = live_memory(ok)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                report["sampled_host_mib"] = "BLOCKED " + type(error).__name__
    else:
        report["live_inference_calls"] = 0
        report["fake_rpc_attempts"] = sum(r["inference_attempts"] for r in frames)


def main():
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", choices=["stub", "fake", "live-4b"], default="fake")
    parser.add_argument("--suite", choices=["m1", "frozen"], default="m1")
    args = parser.parse_args()
    if args.runtime == "live-4b" and os.environ.get("VISION_REVIEW_LIVE_4B") != "1":
        parser.error("live-4b also requires VISION_REVIEW_LIVE_4B=1")
    tag = now().strftime("%Y%m%d-%H%M%SZ-") + secrets.token_hex(4)
    folder = ROOT / "data" / "review-runtime-smoke" / tag
    folder.mkdir(parents=True)
    files = [Path(__file__), Path(evaluation.__file__), ROOT / "review_http_smoke.py", ROOT / "review_loop_smoke.py",
             *(BIN / (b + ".exe") for b in ("vision-backend", "worker_loop", "worker_drain", "review_worker"))]
    if args.runtime == "fake":
        files.append(ROOT.parent / "core" / "review_runtime_fake.py")
    if args.runtime == "live-4b":
        files.extend([ROOT.parent / "core" / f for f in ("review_runtime_adapter.py", "run_local.py")])
    report = dict(started=now().isoformat(), runtime=args.runtime, suite=args.suite, result="FAIL",
                  steps=[], reviews=[], sha256={p.name: sha(p) if p.exists() else None for p in files})
    lab = Lab(folder, report)
    try:
        (m1 if args.suite == "m1" else frozen)(lab)
        assert lab.rows("SELECT COUNT(*) FROM worker_incidents") == [(1,)]
        assert lab.rows("SELECT COUNT(*) FROM local_inbox") == [(1,)]
        assert lab.rows("SELECT COUNT(*) FROM worker_outbox WHERE kind='alert'") == [(1,)]
        for table in ("semantic_reviews", "review_request_ledger", "semantic_results"):
            assert lab.rows(f"SELECT COUNT(*) FROM {table}") == [(len(report["reviews"]),)]
        for table in ("semantic_reviews", "semantic_results", "review_request_ledger",
                      "workflow_audit", "audit_log", "request_receipts"):
            assert CANARY not in str(lab.rows(f"SELECT * FROM {table}"))
        assert lab.rows("PRAGMA user_version") == [(8,)]
        assert lab.rows("PRAGMA integrity_check") == [("ok",)] and not lab.rows("PRAGMA foreign_key_check")
        assert all(sha(p) == report["sha256"][p.name] for p in files), "artifacts changed during run"
        report["result"] = "PASS"
    except Blocked as error:
        report.update(result="BLOCKED", reason=str(error))
        return 2
    finally:
        summarize(report)
        report["ended"] = now().isoformat()
        evidence = folder / "result.json"
        evidence.write_text(json.dumps(report, indent=2), encoding="utf8")
        print(f"PHASE2A={report['result']} EVIDENCE={evidence} SHA256={sha(evidence)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
