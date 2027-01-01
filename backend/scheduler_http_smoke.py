"""Real loopback API + independently running continuous worker, no model or sends.
Proves clock-only alert across worker downtime, no duplicate, and recovery.
"""
import datetime as dt,http.client,json,os,pathlib,queue,secrets,subprocess,threading,time,sqlite3
root=pathlib.Path(__file__).resolve().parent
tag=dt.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+secrets.token_hex(3)
out=root/"data"/"scheduler-smoke"/tag;out.mkdir(parents=True)
token=secrets.token_urlsafe(32);env=os.environ.copy()
db=out/"vision.sqlite"
env.update(VISION_DEMO="1",VISION_API_TOKEN=token,VISION_DB_PATH=str(db),VISION_PORT="0")
flags=subprocess.CREATE_NO_WINDOW
p=subprocess.Popen([str(root/"target"/"debug"/"vision-backend.exe")],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env,cwd=root,creationflags=flags)
q=queue.Queue()
def read():
    for line in p.stdout:q.put(line)
threading.Thread(target=read,daemon=True).start()
worker=None;c=None;logs=[]
def start_worker(seconds):
    global worker
    worker=subprocess.Popen([str(root/"target"/"debug"/"worker_loop.exe"),"--seconds",str(seconds)],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env,cwd=root,creationflags=flags)
    return worker
def wait_worker():
    global worker
    stdout,_=worker.communicate(timeout=20);assert worker.returncode==0,stdout
    logs.append(stdout.strip());worker=None
def stop(proc):
    if proc and proc.poll() is None:
        proc.terminate()
        try:proc.wait(timeout=5)
        except subprocess.TimeoutExpired:proc.kill();proc.wait()
def wait_for(fn,seconds=6):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        x=fn()
        if x:return x
        time.sleep(.1)
    raise AssertionError("condition timeout")
now=lambda:dt.datetime.now(dt.timezone.utc)
base="/v1/projects/P1/outbox"
try:
    line=q.get(timeout=10);assert "listening at http://127.0.0.1:" in line,line
    port=int(line.strip().split(":")[-1]);c=http.client.HTTPConnection("127.0.0.1",port,timeout=10)
    def req(method,path,body=None,auth=True,code=200):
        h={"Content-Type":"application/json"}
        if auth:h["Authorization"]="Bearer "+token
        c.request(method,path,json.dumps(body).encode() if body is not None else None,h)
        r=c.getresponse();raw=json.loads(r.read());assert r.status==code,(path,r.status,raw);return raw
    def entries():return req("GET",base)["entries"]
    def build(rev,status):return {"source_id":"demo-ci","project_ref":"demo-project","event_id":f"b{rev}","entity_id":"A","revision":rev,"occurred_at":now().isoformat(),"payload":{"kind":"build","status":status}}
    due=now()+dt.timedelta(seconds=6)
    goal={"source_id":"demo-tasks","project_ref":"demo-project","event_id":"g1","entity_id":"G","revision":1,"occurred_at":now().isoformat(),"payload":{"kind":"goal","deadline":(due+dt.timedelta(minutes=20)).isoformat(),"note":"Synthetic deadline","candidates":["A","B"],"required_artifact":"A"}}
    req("POST","/v1/events",goal,code=201);req("POST","/v1/events",build(1,"failed"),code=201)
    start_worker(2);wait_worker();assert not entries(),"early alert"
    with sqlite3.connect(db) as con:
        assert con.execute("select count(*) from evaluation_jobs where status='succeeded'").fetchone()[0]==2
        assert con.execute("select count(*) from worker_deadlines where evaluated_at is null").fetchone()[0]==1
        assert con.execute("select count(*) from events").fetchone()[0]==2
    # Worker is offline when timer first becomes due; restart catches it.
    time.sleep(max(0,(due-now()).total_seconds()+.25))
    resumed=now();start_worker(5)
    rows=wait_for(entries);alert_lag=(now()-resumed).total_seconds()
    assert len(rows)==1 and rows[0]["kind"]=="alert";identifier=rows[0]["id"]
    with sqlite3.connect(db) as con:
        assert con.execute("select count(*) from events").fetchone()[0]==2
        audit=con.execute("select due_at,evaluated_at,outcome from worker_deadlines").fetchone()
        assert audit[2]=="committed"
    inbox="/v1/projects/P1/inbox"
    first=wait_for(lambda:req("GET",inbox)["entries"])[0]
    assert first["published_kind"]=="alert" and first["opened_at"] is None
    request_open=f"{inbox}/{first['incident_id']}/open"
    req("POST",request_open,{"expected_outbox_id":first["outbox_id"]},code=200)
    assert req("GET",inbox)["entries"][0]["opened_at"] is not None
    req("POST","/v1/events",build(2,"passed"),code=201)
    rows=wait_for(lambda:entries() if len(entries())==2 else None)
    assert [r["kind"] for r in rows]==["alert","resolved"]
    assert req("GET",f"{base}/{identifier}/card")["state"]=="resolved"
    req("GET","/v1/projects/P2/outbox",code=403)
    latest=wait_for(lambda: (r:=req("GET",inbox)["entries"]) if (r:=req("GET",inbox)["entries"]) and r[0]["published_kind"]=="resolved" else None)[0]
    assert latest["incident_id"]==first["incident_id"] and latest["opened_at"] is None
    req("POST",request_open,{"expected_outbox_id":first["outbox_id"]},code=409)
    req("GET","/v1/projects/P2/inbox",code=403)
    req("GET",inbox,auth=False,code=401)
    wait_worker()
    start_worker(2);wait_worker();assert len(entries())==2
    assert len(req("GET",inbox)["entries"])==1
    with sqlite3.connect(db) as con:
        assert con.execute("select count(*) from local_delivery_receipts where outcome='published'").fetchone()[0]==2

    result={"result":"PASS","timer_after_restart_s":round(alert_lag,3),"deadline_audit":audit,"early_alerts":0,"clock_only_events_added":0,"alerts":1,"resolved":1,"third_restart_duplicates":0,"local_inbox_cards":1,"local_published_receipts":2,"ack_stale_conflict":True,"logs":logs,"no_model":True,"no_external_send":True}
    (out/"result.json").write_text(json.dumps(result,indent=2),encoding="utf8");print(json.dumps(result,indent=2));print("EVIDENCE="+str(out))
finally:
    if c:c.close()
    stop(worker);stop(p)
    print("Owned smoke processes stopped.")
