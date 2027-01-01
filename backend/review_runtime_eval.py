"""Pinned synthetic samples for review_runtime_smoke.py. No model or DB access."""
import json
import math
import re

from review_http_smoke import ROOT, sha


PINNED = {
    "astra/worker_holdout.jsonl": "3237ace2c9ec9f9de72881793c74a1c698145bfc196ad1b1d55a414b2d516496",
    "astra/worker_holdout_gold.jsonl": "9a42481aa9b3231716b0e8b9624b8a6ab301cd74bdb1ce19ebd6e4fd859c01e5",
    "tony-lab/inputs.jsonl": "cd852a045b13bc0b2076e3e4a8ee95e304fd3c63242c6c4cca0b2295b7a2b575",
    "tony-lab/gold.jsonl": "89ad6507e29e68ba73b36639d788d685dcf55a9a426f3335e8687d193875e3cd",
}
SAMPLE = ("WHO001", "WHO004", "WHO005", "WHO008", "WHO019", "WHO032")
MISSING = "WHO009"


def read_pinned(name, report):
    path = ROOT.parent / "training" / name
    actual = sha(path)
    assert actual == PINNED[name], name
    report["sha256"][name] = actual
    rows = [json.loads(line) for line in path.read_text(encoding="utf8").splitlines()]
    return {row["id"]: row for row in rows}


def inputs(report):
    # Tony goal A only. Preserve authoritative and late revision order. The two
    # other goals have no equivalent VISION capability and never enter a prompt.
    cases = read_pinned("tony-lab/inputs.jsonl", report)
    controls = []
    for key in ("T01", "T02"):
        case = cases[key]
        history = []
        for event in case["events"][:2]:
            rev, state = re.match(r"A: CI rev(\d+) (PASS|FAIL)", event["fact"]).groups()
            history.append((int(rev), "passed" if state == "PASS" else "failed"))
        controls.append((key + "-A", case["goals"][0]["goal"], history))
    rows = read_pinned("astra/worker_holdout.jsonl", report)
    contexts = {key: rows[key]["context"] for key in (*SAMPLE, MISSING)}
    assert all(c["draft"] is None for c in contexts.values())
    report.update(gpt_reference="NOT RUN", gpt_replay="NOT RUN",
                  projection="Tony goal A only, deterministic. Astra null draft, sorted candidates, "
                             "synthetic FAILs. WHO009 missing one build, excluded from model scoring.")
    return controls, contexts


def score(report):
    # Only the scorer opens gold, after every worker has stopped.
    assert [trace["case"] for trace in report["reviews"]] == list(SAMPLE)
    tony = read_pinned("tony-lab/gold.jsonl", report)
    for outcome in ("alert", "quiet"):
        key, target = report["deterministic"][outcome].split("-")
        [item] = [r for r in tony[key]["items"] if r["target"] == target]
        assert item["decision"] == outcome
    gold = read_pinned("astra/worker_holdout_gold.jsonl", report)
    live = report["runtime"] == "live-4b"
    totals = dict(n=len(SAMPLE), card_exact=0, card_false_select=0, unknown_proof=0)
    if live:
        totals.update(raw_exact=0, raw_false_select=0)
    for trace in report["reviews"]:
        expected = gold[trace["case"]]["expected"]["selected"]
        candidate = trace["card"]["candidate"]
        selected = [candidate] if candidate else []
        trace["expected"] = expected
        totals["card_exact"] += int(selected == expected)
        totals["card_false_select"] += int(bool(selected) and not expected)
        totals["unknown_proof"] += int(trace["proof"] == "unknown")
        if live:
            raw = trace["rpc"]["raw_selected"]
            totals["raw_exact"] += int(raw == expected)
            totals["raw_false_select"] += int(bool(raw) and not expected)
    report["astra"] = totals


def timing(samples):
    """Nearest-rank percentiles. Small synthetic samples are descriptive only."""
    values = sorted(samples)
    if not values:
        return None
    return dict(n=len(values), p50=values[math.ceil(.50 * len(values))-1],
                p95=values[math.ceil(.95 * len(values))-1])
