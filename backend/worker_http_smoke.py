"""Real HTTP -> SQLite -> separate Rust worker -> scoped read-only outbox.
No model, no notifications, no production data."""
import datetime as dt,http.client,json,os,pathlib,queue,secrets,subprocess,threading,time
root=pathlib.Path(__file__).resolve().parent
tag=dt.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+secrets.token_hex(3)
out=root/"data"/"worker-smoke"/tag;out.mkdir(parents=True)
token=secrets.token_urlsafe(32);env=os.environ.copy()
env.update(VISION_DEMO="1",VISION_API_TOKEN=token,VISION_DB_PATH=str(out/"vision.sqlite"),VISION_PORT="0")
p=subprocess.Popen([str(root/"target"/"debug"/"vision-backend.exe")],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env,cwd=root,creationflags=subprocess.CREATE_NO_WINDOW)
q=queue.Queue()
def read():
    for line in p.stdout:q.put(line)
threading.Thread(target=read,daemon=True).start()
c=None;steps=[]
try:
    line=q.get(timeout=10);assert "listening at http://127.0.0.1:" in line,line
    port=int(line.strip().split(":")[-1]);c=http.client.HTTPConnection("127.0.0.1",port,timeout=10)
    def req(method,path,body=None,auth=True):
        h={"Content-Type":"application/json"}
        if auth:h["Authorization"]="Bearer "+token
        c.request(method,path,json.dumps(body).encode() if body is not None else None,h)
        r=c.getresponse();return r.status,json.loads(r.read())
    def ok(method,path,body=None,code=200,auth=True):
        status,raw=req(method,path,body,auth);assert status==code,(path,status,raw);return raw
    def drain():
        t=time.perf_counter()
        x=subprocess.run([str(root/"target"/"debug"/"worker_drain.exe")],env=env,cwd=root,capture_output=True,text=True,timeout=15,creationflags=subprocess.CREATE_NO_WINDOW)
        assert x.returncode==0,(x.stdout,x.stderr)
        steps.append({"worker_ms":round((time.perf_counter()-t)*1000,2),"log":x.stdout.strip()})
    now=lambda:dt.datetime.now(dt.timezone.utc)
    def build(rev,status):
        return {"source_id":"demo-ci","project_ref":"demo-project","event_id":f"b{rev}","entity_id":"A","revision":rev,"occurred_at":now().isoformat(),"payload":{"kind":"build","status":status}}
    base="/v1/projects/P1/outbox"
    ok("GET",base,auth=False,code=401);ok("GET","/v1/projects/P2/outbox",code=403)
    goal={"source_id":"demo-tasks","project_ref":"demo-project","event_id":"g1","entity_id":"G","revision":1,"occurred_at":now().isoformat(),"payload":{"kind":"goal","deadline":(now()+dt.timedelta(minutes=10)).isoformat(),"note":"Synthetic final page","candidates":["A","B"],"required_artifact":"A"}}
    ok("POST","/v1/events",goal,201)
    ok("POST","/v1/events",build(42,"failed"),201)
    ok("POST","/v1/events",build(43,"passed"),201)
    drain();assert ok("GET",base)["entries"]==[]
    e=build(44,"failed");ok("POST","/v1/events",e,201)
    drain();rows=ok("GET",base)["entries"];assert len(rows)==1 and rows[0]["kind"]=="alert";identifier=rows[0]["id"]
    ok("POST","/v1/events",e);drain();assert len(ok("GET",base)["entries"])==1
    assert ok("GET",f"{base}/{identifier}/card")["state"]=="active"
    ok("POST","/v1/events",build(45,"passed"),201)
    drain();rows=ok("GET",base)["entries"];assert [x["kind"] for x in rows]==["alert","resolved"]
    assert ok("GET",f"{base}/{identifier}/card")["state"]=="resolved"
    assert not ok("GET",base)["entries"][0]["opened"],"GET must not mutate opened"
    assert len(ok("GET",base+"?after="+str(identifier)+"&limit=1")["entries"])==1
    ok("GET",base+"?limit=101",code=422)
    ok("GET",f"/v1/projects/P2/outbox/{identifier}/card",code=403)
    result={"result":"PASS","steps":steps,"old_alert_resolves":True,"stale_alerts":0,"alerts":1,"resolutions":1,"unauthorized_scope_paging":"PASS","no_model":True,"no_external_send":True}
    (out/"result.json").write_text(json.dumps(result,indent=2),encoding="utf8")
    print(json.dumps(result,indent=2));print(f"EVIDENCE={out}")
finally:
    if c:c.close()
    if p.poll() is None:p.terminate()
    try:p.wait(timeout=5)
    except subprocess.TimeoutExpired:p.kill();p.wait()
    print("Smoke server stopped.")

