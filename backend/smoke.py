"""Actual loopback smoke of Rust backend; no external network or AI."""
import ctypes,ctypes.wintypes as w,datetime as dt,http.client,json,os,pathlib,queue,secrets,statistics,subprocess,threading,time
root=pathlib.Path(__file__).resolve().parent
tag=dt.datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+secrets.token_hex(3);out=root/"data"/"smoke"/tag;out.mkdir(parents=True)
token=secrets.token_urlsafe(32);env=os.environ.copy();env.update(VISION_DEMO="1",VISION_API_TOKEN=token,VISION_DB_PATH=str(out/"vision.sqlite"),VISION_PORT="0")
p=subprocess.Popen([str(root/"target"/"debug"/"vision-backend.exe")],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env,cwd=root,creationflags=subprocess.CREATE_NO_WINDOW)
q=queue.Queue()
def read():
    for line in p.stdout:q.put(line)
threading.Thread(target=read,daemon=True).start()
class Counters(ctypes.Structure):
    _fields_=[("cb",w.DWORD),("PageFaultCount",w.DWORD)]+[(n,ctypes.c_size_t) for n in ("PeakWorkingSetSize","WorkingSetSize","QuotaPeakPagedPoolUsage","QuotaPagedPoolUsage","QuotaPeakNonPagedPoolUsage","QuotaNonPagedPoolUsage","PagefileUsage","PeakPagefileUsage")]
def mem():
    m=Counters();m.cb=ctypes.sizeof(m)
    if not ctypes.windll.psapi.GetProcessMemoryInfo(w.HANDLE(int(p._handle)),ctypes.byref(m),m.cb):raise OSError("memory measurement failed")
    return {"working_set_mib":round(m.WorkingSetSize/1048576,2),"peak_working_set_mib":round(m.PeakWorkingSetSize/1048576,2)}
try:
    line=q.get(timeout=10);assert "listening at http://127.0.0.1:" in line,line
    port=int(line.strip().split(":")[-1]);c=http.client.HTTPConnection("127.0.0.1",port,timeout=5)
    def req(method,path,body=None,auth=True):
        h={"Content-Type":"application/json"}
        if auth:h["Authorization"]="Bearer "+token
        c.request(method,path,json.dumps(body).encode() if body is not None else None,h)
        r=c.getresponse();return r.status,json.loads(r.read())
    assert req("GET","/health",auth=False)[0]==200
    assert req("GET","/v1/projects/P1/state",auth=False)[0]==401
    idle=mem();times=[]
    occ=(dt.datetime.now(dt.timezone.utc)-dt.timedelta(seconds=5)).isoformat()
    for rev in range(1,101):
        e={"source_id":"demo-ci","project_ref":"demo-project","event_id":f"evt-{rev}","entity_id":"A","revision":rev,"occurred_at":occ,"payload":{"kind":"build","status":"passed" if rev%2==0 else "failed"}}
        t=time.perf_counter_ns();code,v=req("POST","/v1/events",e);times.append((time.perf_counter_ns()-t)/1e6);assert code==201,(code,v)
    code,v=req("POST","/v1/events",e);assert code==200 and not v["inserted"],v
    bad=dict(e);bad["payload"]={"kind":"build","status":"failed"};assert req("POST","/v1/events",bad)[0]==409
    code,v=req("GET","/v1/projects/P1/state");assert code==200 and v["facts"][0]["revision"]==100 and v["facts"][0]["payload"]["status"]=="passed"
    goal={"source_id":"demo-tasks","project_ref":"demo-project","event_id":"goal-1","entity_id":"demo","revision":1,"occurred_at":occ,"payload":{"kind":"goal","deadline":(dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=20)).isoformat(),"note":"A dùng nộp; B chỉ tập dượt.","candidates":["A","B"],"required_artifact":None}}
    assert req("POST","/v1/events",goal)[0]==201
    code,context=req("GET","/v1/projects/P1/goals/demo/context");assert code==200 and context["candidate_builds"][0]["revision"]==100 and context["missing_candidates"]==["B"]
    assert req("GET","/v1/projects/P2/state")[0]==403
    metrics={"scope":"synthetic real loopback HTTP / debug build, sequential HTTP+SQLite insert; no LLM and no Python timing comparison","events":100,"median_http_ingest_ms":round(statistics.median(times),3),"p95_http_ingest_ms":round(sorted(times)[94],3),"idle":idle,"after":mem(),"state_revision":100,"auth_duplicate_conflict_context":"PASS","db":str(out/"vision.sqlite")}
    (out/"metrics.json").write_text(json.dumps(metrics,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps(metrics,ensure_ascii=False,indent=2));c.close()
finally:
    if p.poll() is None:p.terminate()
    try:p.wait(timeout=5)
    except subprocess.TimeoutExpired:p.kill();p.wait()
    print("Smoke server stopped.")

