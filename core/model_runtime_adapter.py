"""Private stdio adapter for Rust broker smoke; fixed synthetic tasks only.
Owns at most one llama-server process, no RPC network surface or actual actions.
"""
import sys,json,pathlib,time,os,math,secrets,socket,subprocess,threading,http.client
from run_local import ram,gpu,base,exe,model,request
from host_slot import HostSlot
ROOT=pathlib.Path(__file__).resolve().parent.parent
MODELS={"4B":model,"8B":ROOT/"models"/"Qwen3-VL-8B-Instruct"/"Qwen3-VL-8B-Instruct-Q3_K_M.gguf"}
IDS={"A1","A2","A3"}
FACTS=("M\u1ee5c ti\u00eau: chu\u1ea9n b\u1ecb b\u1ea3n tr\u00ecnh di\u1ec5n cu\u1ed1i \u0111\u1ec3 g\u1eedi ng\u01b0\u1eddi h\u01b0\u1edbng d\u1eabn. "
       "A1 l\u00e0 video cu\u1ed1i, A2 l\u00e0 web cu\u1ed1i, A3 l\u00e0 video nh\u00e1p. "
       "Kh\u00f4ng c\u00f3 th\u00f4ng tin \u0111\u1ecbnh d\u1ea1ng n\u00e0o \u0111\u01b0\u1ee3c y\u00eau c\u1ea7u. "
       "N\u1ebfu kh\u00f4ng x\u00e1c \u0111\u1ecbnh duy nh\u1ea5t, tr\u1ea3 danh s\u00e1ch r\u1ed7ng.")
def validate_request(x):
    if not isinstance(x,dict):raise ValueError("object required")
    op=x.get("op")
    if op in ("resources","stop","exit") and set(x)=={"op"}:return x
    if op=="load" and set(x)=={"op","model"} and x["model"] in MODELS:return x
    if op=="infer":
        task=x.get("task")
        if task in ("semantic","chat") and set(x)=={"op","task"}:return x
        if task=="review" and set(x)=={"op","task","draft"}:
            d=x["draft"]
            if isinstance(d,list) and all(isinstance(a,str) and a in IDS for a in d) and len(d)==len(set(d)):return x
    raise ValueError("operation not permitted by fixed smoke contract")
def build_prompt(task,draft,model_id):
    system="B\u1ea1n l\u00e0 VISION. D\u1ef1a tr\u00ean d\u1eef ki\u1ec7n, kh\u00f4ng \u0111o\u00e1n hay th\u1ef1c thi h\u00e0nh \u0111\u1ed9ng."
    p={"model":model_id,"stream":False,"temperature":0,"seed":42,"cache_prompt":False,"max_tokens":64}
    if task=="chat":
        p["messages"]=[{"role":"system","content":system},{"role":"user","content":"Ch\u00e0o VISION, gi\u1edbi thi\u1ec7u b\u1ea3n th\u00e2n b\u1eb1ng m\u1ed9t c\u00e2u ti\u1ebfng Vi\u1ec7t."}]
    else:
        q=FACTS
        if task=="review":q+="\nUnverified draft from another assistant: "+json.dumps(draft)+". Ki\u1ec3m tra \u0111\u1ed9c l\u1eadp, s\u1eeda n\u1ebfu sai."
        p["messages"]=[{"role":"system","content":system},{"role":"user","content":q}]
        schema={"type":"object","properties":{"selected":{"type":"array","items":{"type":"string","enum":sorted(IDS)},"maxItems":3}},"required":["selected"],"additionalProperties":False}
        p["response_format"]={"type":"json_schema","json_schema":{"name":"selected","strict":True,"schema":schema}}
    return p
def resources():
    v,t=gpu()
    return {"ram_free_mib":ram(),"vram_free_mib":v,"gpu_temp_c":math.ceil(t),"interactive_waiting":False}
class Runtime:
    def __init__(self,context=512):
        if context not in (512,1024):raise ValueError("runtime context")
        self.context=context
        self.slot=None
        self.slot_fault=False
        self.p=None;self.model=None;self.port=None;self.key=None;self.model_id=None;self.stop_flag=None;self.threads=[];self.log=None;self.watchdog=[]
        self.logs=ROOT/"benchmarks"/"2026-12-28"/"dual-reasoning"/("live-switch-"+time.strftime("%Y%m%d-%H%M%S")+"-"+secrets.token_hex(2))
        self.logs.mkdir(exist_ok=False)
    def load(self,label):
        if self.slot_fault: raise RuntimeError("unverified runtime exit")
        if self.p is not None or self.slot is not None:raise RuntimeError("owned slot already occupied")
        self.slot=HostSlot().__enter__()
        try:
            return self._load(label)
        except BaseException:
            # If _load already stopped the runtime, this is a no-op. Unverified
            # spawn/exit leaves a dirty marker, never returns a clean slot.
            if self.p is not None:
                self.stop()
            elif self.slot is not None:
                slot,self.slot=self.slot,None
                self.slot_fault=not slot.safe
                slot.__exit__(None,None,None)
            raise
    def _load(self,label):
        res=resources()
        threshold=4500 if label=="4B" else 5900
        active=subprocess.check_output(["tasklist","/FI","IMAGENAME eq llama-server.exe","/FO","CSV","/NH"],creationflags=subprocess.CREATE_NO_WINDOW,text=True,timeout=5)
        if res["ram_free_mib"]<threshold or res["vram_free_mib"]<3050 or res["gpu_temp_c"]>=80 or "llama-server.exe" in active.lower():
            raise RuntimeError("resource preflight rejected; no process started")
        path=MODELS[label]
        if not path.is_file() or not exe.is_file():raise RuntimeError("known model/runtime missing")
        with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
        key=secrets.token_urlsafe(24);env=os.environ.copy();env["PATH"]=str(base/"vendor"/"win-llama-cuda-vendor-v2")+";"+env["PATH"]
        env["NO_PROXY"]="127.0.0.1,localhost";env["no_proxy"]=env["NO_PROXY"]
        flags=[str(exe),"-m",str(path),"--host","127.0.0.1","--port",str(port),"--device","CUDA0","-ngl","99" if label=="4B" else "auto","-c",str(self.context),"-b","64","-ub","64","-t","3","-tb","3","-np","1","--fit","off" if label=="4B" else "on","--load-mode","mmap","--cache-ram","0","--no-warmup","--no-webui","-fa","off","--cors-origins","localhost","--no-cors-credentials","--no-agent","--api-key",key]
        if label=="8B":flags+=["--fit-target","384","--fit-ctx",str(self.context)]
        self.log=(self.logs/(label+"-"+secrets.token_hex(3)+".log")).open("xb")
        started=time.perf_counter()
        self.slot.mark_spawn_attempt()
        try:self.p=subprocess.Popen(flags,cwd=str(exe.parent),env=env,stdout=self.log,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW)
        except BaseException:self.log.close();self.log=None;raise
        self.model=label;self.port=port;self.key=key;self.stop_flag=threading.Event();self.watchdog=[]
        proc=self.p;stop=self.stop_flag;limits=self.watchdog
        def mon_ram():
            while not stop.wait(.1) and proc.poll() is None:
                try:
                    if ram()<1000:limits.append("RAM below 1000MiB");proc.terminate();return
                except Exception:limits.append("RAM monitor error");proc.terminate();return
        def mon_gpu():
            while not stop.wait(.6) and proc.poll() is None:
                try:
                    v,t=gpu()
                    if v<128 or t>=86:limits.append("VRAM or temperature watchdog");proc.terminate();return
                except Exception:limits.append("GPU monitor error");proc.terminate();return
        self.threads=[threading.Thread(target=f,daemon=True) for f in (mon_ram,mon_gpu)]
        for t in self.threads:t.start()
        try:
            deadline=time.monotonic()+80
            while time.monotonic()<deadline and proc.poll() is None:
                try:
                    if request(port,key,"/health").get("status")=="ok":break
                except Exception:pass
                time.sleep(.25)
            else:raise RuntimeError("owned runtime did not become ready")
            m=request(port,key,"/v1/models")["data"]
            if len(m)!=1 or not m[0].get("id"):raise RuntimeError("unexpected model catalog")
            self.model_id=m[0]["id"]
            return {"pid":proc.pid,"model":label,"ready":True,"elapsed_s":round(time.perf_counter()-started,4)}
        except BaseException:
            self.stop()
            raise
    def infer(self,task,draft=None):
        if self.p is None or self.p.poll() is not None or self.model_id is None:raise RuntimeError("owned runtime unavailable")
        r=resources()
        if r["ram_free_mib"]<1200 or r["vram_free_mib"]<128 or r["gpu_temp_c"]>=86:raise RuntimeError("warm resource guard")
        p=build_prompt(task,draft,self.model_id)
        c=http.client.HTTPConnection("127.0.0.1",self.port,timeout=90)
        started=time.perf_counter()
        try:
            c.request("POST","/v1/chat/completions",json.dumps(p,ensure_ascii=False).encode("utf-8"),{"Authorization":"Bearer "+self.key,"Content-Type":"application/json"})
            response=c.getresponse();raw=response.read(131073)
            if response.status!=200 or len(raw)>131072:raise RuntimeError("local completion failed")
            j=json.loads(raw);answer=j["choices"][0]["message"]["content"]
            if task!="chat":
                d=json.loads(answer)
                if not isinstance(d,dict) or set(d)!={"selected"} or not isinstance(d["selected"],list) or not all(isinstance(k,str) and k in IDS for k in d["selected"]) or len(d["selected"])!=len(set(d["selected"])):raise RuntimeError("invalid selected IDs")
                answer=d
            return {"model":self.model,"pid":self.p.pid,"answer":answer,"elapsed_s":round(time.perf_counter()-started,4)}
        finally:c.close()
    def stop(self):
        if self.p is None:
            if self.slot_fault: raise RuntimeError("unverified runtime exit")
            if self.slot is not None:
                slot,self.slot=self.slot,None
                if not slot.safe:
                    self.slot_fault=True
                    slot.__exit__(None,None,None)
                    raise RuntimeError("unverified runtime spawn")
                slot.__exit__(None,None,None)
            return {"verified_exit":True,"pid":None,"elapsed_s":0}
        start=time.perf_counter();proc=self.p
        if self.stop_flag:self.stop_flag.set()
        if proc.poll() is None:proc.terminate()
        try:proc.wait(5)
        except subprocess.TimeoutExpired:proc.kill();proc.wait()
        if proc.poll() is None:raise RuntimeError("owned process exit not confirmed")
        if self.slot is not None:
            slot,self.slot=self.slot,None
            slot.mark_verified_exit()
            slot.__exit__(None,None,None)
        for t in self.threads:t.join(4)
        if self.log:self.log.close()
        result={"verified_exit":True,"pid":proc.pid,"elapsed_s":round(time.perf_counter()-start,4),"watchdog":self.watchdog}
        self.p=None;self.key=None;self.model=None;self.port=None;self.model_id=None;self.log=None;self.threads=[]
        return result
def main():
    rt=Runtime()
    try:
        while True:
            line=sys.stdin.buffer.readline(4097)
            if not line:break
            if len(line)>4096:raise ValueError("oversized transport line")
            try:
                x=validate_request(json.loads(line))
                op=x["op"]
                if op=="exit":
                    print(json.dumps({"ok":True,**rt.stop()}),flush=True);break
                if op=="resources":res={"resources":resources()}
                elif op=="load":res=rt.load(x["model"])
                elif op=="infer":res=rt.infer(x["task"],x.get("draft"))
                elif op=="stop":res=rt.stop()
                else:raise ValueError("unhandled request")
                print(json.dumps({"ok":True,**res},ensure_ascii=True),flush=True)
            except Exception as e:
                print(json.dumps({"ok":False,"error":str(e)},ensure_ascii=True),flush=True)
    finally:rt.stop()
if __name__=="__main__":main()

