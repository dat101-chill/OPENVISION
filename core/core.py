"""VISION v0: local event/replay core. It never executes external actions."""
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import json
import sqlite3
import re
from contextlib import contextmanager

def stamp(s):
    if not isinstance(s,str): raise ValueError("Timestamp must be ISO string")
    dt=datetime.fromisoformat(s.replace("Z","+00:00"))
    if dt.tzinfo is None: raise ValueError("Timezone is required")
    return dt.astimezone(timezone.utc)

def iso(s): return stamp(s).isoformat(timespec="microseconds")
def ident(s):
    if not isinstance(s,str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}",s):
        raise ValueError("Invalid identifier")
    return s
def canonical(v): return json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(",",":"))

@dataclass(frozen=True)
class Event:
    source:str
    id:str
    kind:str
    project:str
    occurred_at:str
    observed_at:str
    data:dict
    @property
    def ref(self): return f"{self.source}:{self.id}"
    def validate(self):
        for s in (self.source,self.id,self.project):ident(s)
        if self.kind not in ("goal","build"):raise ValueError("Unsupported event kind")
        if stamp(self.observed_at)<stamp(self.occurred_at):raise ValueError("observation before occurrence")
        if not isinstance(self.data,dict):raise ValueError("Expected object")
        if self.kind=="goal":
            if not {"goal_id","deadline","artifacts","note"}<=set(self.data) or set(self.data)-{"goal_id","deadline","artifacts","note","required_artifact"}:raise ValueError("Goal schema")
            ident(self.data["goal_id"]);stamp(self.data["deadline"])
            a=self.data["artifacts"]
            if not isinstance(a,list) or not 1<=len(a)<=16 or len(set(ident(x) for x in a))!=len(a):raise ValueError("Invalid artifacts")
            if not isinstance(self.data["note"],str) or len(self.data["note"])>2000:raise ValueError("Invalid note")
            if "required_artifact" in self.data and self.data["required_artifact"] not in a:raise ValueError("Invalid required artifact")
        else:
            if set(self.data)!={"artifact","status"} or self.data["status"] not in ("failed","passed"):raise ValueError("Build schema")
            ident(self.data["artifact"])
        return self

def normalize_webhook(raw,mapping):
    try:p=mapping[raw["project_id"]]
    except KeyError as e:raise ValueError("Unmapped project") from e
    return Event("webhook",raw["event_id"],"goal",p,raw["occurred_at"],raw["observed_at"],raw["payload"]).validate()
def normalize_review_row(raw,mapping):
    try:p=mapping[raw["project_ref"]]
    except KeyError as e:raise ValueError("Unmapped project") from e
    return Event("review",raw["change_id"],"goal",p,raw["changed_at"],raw["observed_at"],raw["row"]).validate()

class Store:
    def __init__(self,path):
        self.db=sqlite3.connect(path)
        self.db.row_factory=sqlite3.Row
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS events(source TEXT,id TEXT,kind TEXT,project TEXT,occurred TEXT,observed TEXT,data TEXT,PRIMARY KEY(source,id));
        CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY AUTOINCREMENT,key TEXT,kind TEXT,at TEXT,evidence TEXT,UNIQUE(key,kind));
        CREATE TABLE IF NOT EXISTS active(goalkey TEXT PRIMARY KEY,key TEXT,artifact TEXT,failed_at TEXT);
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT);
        """)
    def close(self):self.db.close()
    def ingest(self,event):
        event.validate()
        record=(event.source,event.id,event.kind,event.project,iso(event.occurred_at),iso(event.observed_at),canonical(event.data))
        with self.db:
            old=self.db.execute("SELECT * FROM events WHERE source=? AND id=?",record[:2]).fetchone()
            if old:
                # Redelivery can be observed later, but cannot mutate event content.
                if tuple(old)[:5]!=record[:5] or old["data"]!=record[6]:raise ValueError("Conflicting duplicate")
                return False
            self.db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?)",record)
            return True
    def visible(self,at):
        rows=self.db.execute("SELECT * FROM events WHERE observed<=? AND occurred<=? ORDER BY occurred,observed,source,id",(iso(at),iso(at)))
        return [Event(r["source"],r["id"],r["kind"],r["project"],r["occurred"],r["observed"],json.loads(r["data"])) for r in rows]
    def outbox(self):
        return [{**dict(r),"evidence":json.loads(r["evidence"])} for r in self.db.execute("SELECT * FROM outbox ORDER BY seq")]
    def active(self,g):return self.db.execute("SELECT * FROM active WHERE goalkey=?",(g,)).fetchone()
    def open(self,g,key,artifact,failed_at,at,evidence):
        # Single-process prototype: outbox + current active state committed atomically.
        with self.db:
            c=self.db.execute("INSERT OR IGNORE INTO outbox(key,kind,at,evidence) VALUES(?,?,?,?)",(key,"alert",iso(at),canonical(evidence)))
            if c.rowcount==0:return False
            self.db.execute("INSERT INTO active VALUES(?,?,?,?)",(g,key,artifact,failed_at))
            return True
    def close_alert(self,g,active,at,evidence,kind="resolved"):
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO outbox(key,kind,at,evidence) VALUES(?,?,?,?)",(active["key"],kind,iso(at),canonical(evidence)))
            self.db.execute("DELETE FROM active WHERE goalkey=?",(g,))
    def check_time(self,at):
        ts=iso(at);r=self.db.execute("SELECT v FROM meta WHERE k='last_eval'").fetchone()
        if r and ts<r["v"]:raise ValueError("Evaluation time cannot go backwards")
        with self.db:self.db.execute("INSERT INTO meta VALUES('last_eval',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(ts,))

class Vision:
    def __init__(self,store,linker,lead_minutes=20):
        self.s=store;self.linker=linker;self.lead=timedelta(minutes=lead_minutes);self.cache={}
    def _link(self,g):
        if "required_artifact" in g.data:return g.data["required_artifact"]
        key=g.ref
        if key in self.cache:return self.cache[key]
        try:
            x=self.linker(g)
            if not isinstance(x,dict) or set(x)!={"artifact","evidence"} or x["evidence"]!=g.ref:return None
            a=x["artifact"]
            if a is None:self.cache[key]=None;return None
            if a not in g.data["artifacts"]:return None
            self.cache[key]=a;return a
        except Exception:return None
    def evaluate(self,at):
        self.s.check_time(at)
        events=self.s.visible(at)
        goals={}
        builds={}
        for e in events:
            if e.kind=="goal":goals[(e.project,e.data["goal_id"])]=e
            else:builds.setdefault((e.project,e.data["artifact"]),[]).append(e)
        results=[]
        for (p,gid),g in sorted(goals.items()):
            gkey=canonical([p,gid]);active=self.s.active(gkey)
            current={a:builds.get((p,a),[]) for a in g.data["artifacts"]}
            def result(decision,artifact=None,extra=None):
                return {"project":p,"goal":gid,"decision":decision,"artifact":artifact,"deadline":g.data["deadline"],"evidence":[g.ref]+(extra or [])}
            # No relevant observed failure and no existing alert: no model call necessary.
            if not active and not any(xs and xs[-1].data["status"]=="failed" for xs in current.values()):
                results.append(result("no_action"));continue
            artifact=self._link(g)
            if artifact is None:
                results.append(result("unresolved"));continue
            history=current[artifact]
            latest=history[-1] if history else None
            if active and active["artifact"]!=artifact:
                self.s.close_alert(gkey,active,at,[g.ref],kind="closed_scope")
                active=None
            if not latest:
                results.append(result("no_action",artifact));continue
            if latest.data["status"]=="passed":
                if active:
                    self.s.close_alert(gkey,active,at,[g.ref,latest.ref]);results.append(result("resolved",artifact,[latest.ref]))
                else:results.append(result("no_action",artifact,[latest.ref]))
                continue
            # A previously open episode can have recovered and failed again between ticks.
            if active:
                recovered=next((e for e in history if e.data["status"]=="passed" and iso(e.occurred_at)>active["failed_at"]),None)
                if recovered:
                    self.s.close_alert(gkey,active,at,[g.ref,recovered.ref]);active=None
            if active:
                results.append(result("already_alerted",artifact,[latest.ref]));continue
            if stamp(g.data["deadline"])-stamp(at)>self.lead:
                results.append(result("digest",artifact,[latest.ref]));continue
            episode=latest
            for e in reversed(history):
                if e.data["status"]=="passed":break
                episode=e
            key=canonical([p,gid,artifact,episode.ref])
            created=self.s.open(gkey,key,artifact,iso(episode.occurred_at),at,[g.ref,latest.ref])
            results.append(result("alert" if created else "already_alerted",artifact,[latest.ref]))
        return results

