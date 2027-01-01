"""Read the configured submission's current incident through the local Rust API."""

import http.client
import json
import re
import unicodedata
from urllib.parse import quote


PAGE_SIZE = 100
MAX_PAGES = 4
MAX_RESPONSE = 256 * 1024
SUBMISSION_COMMANDS = {
    "mo the dang chan ban nop",
    "mo the dang chan ba nop",  # Zipformer sometimes hears “bản” as “bà”.
    "mo the ban nop",
    "mo the ba nop",
    "xem the ban nop",
    "xem the ba nop",
}


def is_submission_command(text):
    folded = unicodedata.normalize("NFD", text.casefold().replace("đ", "d"))
    plain = "".join(char for char in folded if not unicodedata.combining(char))
    return " ".join(re.findall(r"[a-z0-9]+", plain)) in SUBMISSION_COMMANDS


class InboxUnavailable(Exception):
    """The bridge cannot safely interpret or access the scoped API response."""


def fact_key(fact):
    fields = tuple(fact[key] for key in ("source_id", "event_id", "project_id", "entity_id", "revision"))
    if not all(isinstance(part, str) and part for part in fields[:4]) or type(fields[4]) is not int:
        raise InboxUnavailable
    return fields


class VoiceInbox:
    def __init__(self, port, token, project, goal):
        if not 1 <= port <= 65535 or not re.fullmatch(r"[A-Za-z0-9._~+/=-]{24,512}", token):
            raise ValueError("Cần port loopback và bearer hợp lệ cho Voice Inbox.")
        if not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) for value in (project, goal)):
            raise ValueError("Project và goal phải là ID backend đã cấu hình.")
        self.port = port
        self.token = token
        self.project = project
        self.goal = goal
        self.base = f"/v1/projects/{quote(project, safe='')}"

    def get(self, path):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=0.65)
        try:
            conn.request("GET", self.base + path, headers={"Authorization": f"Bearer {self.token}"})
            with conn.getresponse() as response:
                if response.status == 404:
                    return None
                if response.status != 200:
                    raise InboxUnavailable
                raw = response.read(MAX_RESPONSE + 1)
            if len(raw) > MAX_RESPONSE:
                raise InboxUnavailable
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise InboxUnavailable
            return data
        except (OSError, http.client.HTTPException, ValueError) as error:
            raise InboxUnavailable from error
        finally:
            conn.close()

    def active_entry(self):
        cursor = 0
        active = None
        for _ in range(MAX_PAGES):
            page = self.get(f"/inbox?after={cursor}&limit={PAGE_SIZE}")
            if page is None:
                raise InboxUnavailable
            entries = page["entries"]
            if not isinstance(entries, list) or len(entries) > PAGE_SIZE:
                raise InboxUnavailable
            for entry in entries:
                next_cursor = entry["outbox_id"]
                if type(next_cursor) is not int or next_cursor <= cursor:
                    raise InboxUnavailable
                cursor = next_cursor
                if (entry["goal_id"], entry["published_kind"], entry["live_state"]) != (self.goal, "alert", "active"):
                    continue
                if active is not None:
                    return "ambiguous", None
                active = entry
            if len(entries) < PAGE_SIZE:
                return ("found", active) if active is not None else ("empty", None)
        return "incomplete", None

    def current_card(self, entry):
        card = self.get(f"/outbox/{entry['outbox_id']}/card")
        if card is None:
            return None
        artifact = entry["artifact"]
        if (card["id"], card["project_id"], card["goal_id"], card["state"], card["artifact"]) != (
            entry["incident_id"], self.project, self.goal, "active", artifact,
        ):
            return None
        evidence = card["evidence"]
        proof_builds = [evidence["current_build"]] if "current_build" in evidence else evidence["builds"]
        proof = next((fact for fact in proof_builds if fact["entity_id"] == artifact), None)
        context = self.get(f"/goals/{quote(self.goal, safe='')}/context")
        if context is None or proof is None:
            return None
        goal = context["goal"]
        if (goal["project_id"], goal["entity_id"], goal["payload"]["required_artifact"]) != (self.project, self.goal, artifact):
            return None
        if fact_key(goal) != fact_key(evidence["goal"]):
            return None
        build = next((fact for fact in context["candidate_builds"] if fact["entity_id"] == artifact), None)
        if build is None or build["project_id"] != self.project or build["payload"]["status"] != "failed":
            return None
        if fact_key(build) != fact_key(proof):
            return None
        return {"artifact": artifact, "revision": build["revision"], "source": build["source_id"],
                "event": build["event_id"], "observed_at": build["observed_at"], "as_of": context["as_of"]}

    def open_submission(self):
        try:
            status, entry = self.active_entry()
            if entry is None:
                return {"status": status}
            card = self.current_card(entry)
            return {"status": "opened", "card": card} if card else {"status": "stale"}
        except (InboxUnavailable, KeyError, TypeError, AttributeError):
            return {"status": "unavailable"}
