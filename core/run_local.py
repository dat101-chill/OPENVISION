"""Start only our isolated 4B when resources are safe, then replay real inference."""
import ctypes,ctypes.wintypes as w,subprocess,os,pathlib,sys,time,socket,secrets,threading,json,http.client

base=pathlib.Path.home()/".lmstudio"/"extensions"/"backends"
exe=base/"llama.cpp-win-x86_64-nvidia-cuda-avx2-2.31.2"/"llama-server.exe"
model=pathlib.Path.home()/".lmstudio"/"models"/"lmstudio-community"/"Qwen3-VL-4B-Instruct-GGUF"/"Qwen3-VL-4B-Instruct-Q4_K_M.gguf"
root=pathlib.Path(__file__).resolve().parent
class Mem(ctypes.Structure):
    _fields_=[("length",w.DWORD),("load",w.DWORD)]+[(n,ctypes.c_ulonglong) for n in ("total","avail","tpage","apage","tv","av","ev")]
def ram():
    m=Mem();m.length=ctypes.sizeof(m)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m)):raise OSError("Cannot measure RAM")
    return m.avail//1048576
def gpu():
    s=subprocess.check_output(["nvidia-smi","--query-gpu=memory.free,temperature.gpu","--format=csv,noheader,nounits"],creationflags=subprocess.CREATE_NO_WINDOW,timeout=3,text=True)
    v,temp=s.strip().splitlines()[0].split(",")
    return int(float(v)),float(temp)
def request(port,key,path):
    c=http.client.HTTPConnection("127.0.0.1",port,timeout=2)
    try:
        c.request("GET",path,headers={"Authorization":"Bearer "+key})
        r=c.getresponse()
        if r.status!=200:raise OSError("HTTP "+str(r.status))
        return json.loads(r.read(65537))
    finally:c.close()
def main():
    from host_slot import HostSlot, SlotBusy, SlotQuarantined
    try:
        with HostSlot() as slot:
            # Explicit no-model probe shares the real chat entry-point lock.
            if "--slot-probe-only" in sys.argv[1:]:
                print("VISION_SLOT_AVAILABLE no_model_started")
                return 0
            return _main(slot)
    except SlotBusy:
        print("VISION_SLOT_BUSY: VISION is processing another task; try again shortly. No model started.")
        return 3
    except SlotQuarantined:
        print("VISION_SLOT_QUARANTINED: verify prior runtime exit. No model started.")
        return 4

def _main(slot):
    jarvis="--jarvis" in sys.argv[1:]
    chat="--chat-bench" in sys.argv[1:] or "--chat" in sys.argv[1:]
    interactive="--chat" in sys.argv[1:]
    voice="--voice-bench" in sys.argv[1:]
    candidate="--candidate-bench" in sys.argv[1:]
    routing="--routing-bench" in sys.argv[1:] or candidate
    if (routing or voice) and (chat or jarvis) or routing and voice: raise ValueError("Select one runtime path")
    if chat and jarvis: raise ValueError("Select one runtime path")
    python=str(root.parent/"lab"/"jarvis-venv"/"Scripts"/"python.exe") if jarvis else sys.executable
    if voice: python=str(root.parent/"lab"/"voice-venv"/"Scripts"/"python.exe")
    if not pathlib.Path(python).is_file():print("BLOCKED: OpenJarvis lab not installed");return 2
    try:
        available=ram();free,temp=gpu()
        active=subprocess.check_output(["tasklist","/FI","IMAGENAME eq llama-server.exe","/FO","CSV","/NH"],creationflags=subprocess.CREATE_NO_WINDOW,text=True,timeout=5)
        if available<(5200 if voice else 4500) or free<3050 or temp>=80 or "llama-server.exe" in active.lower():
            print(f"BLOCKED: RAM free={available} MiB, VRAM free={free} MiB, active llama server={'llama-server.exe' in active.lower()}. Close or unload the existing model yourself before trying. No process started.")
            return 2
    except Exception as e:
        print("BLOCKED: cannot verify resource headroom",type(e).__name__);return 2
    if not exe.is_file() or not model.is_file():
        print("BLOCKED: known runtime or model path missing");return 2
    with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
    key=secrets.token_urlsafe(24);tag=time.strftime("%Y%m%d-%H%M%S")+secrets.token_hex(2)
    env=os.environ.copy();env["PATH"]=str(base/"vendor"/"win-llama-cuda-vendor-v2")+";"+env["PATH"]
    env["VISION_API_KEY"]=key;env["PYTHONUTF8"]="1";env["OPENJARVIS_HOME"]=str(root.parent/"lab"/"jarvis-data");env["NO_PROXY"]="127.0.0.1,localhost";env["no_proxy"]=env["NO_PROXY"]
    flags=[str(exe),"-m",str(model),"--host","127.0.0.1","--port",str(port),"--device","CUDA0","-ngl","99","-c","1536" if routing else "1024" if chat or voice else "512","-b","64","-ub","64","-t","3","-tb","3","-np","1","--fit","off","--load-mode","mmap","--cache-ram","0","--no-warmup","--no-webui","-fa","off","--cors-origins","localhost","--no-cors-credentials","--no-agent","--api-key",key]
    stop=threading.Event();reason=[];p=None
    minram=available;mingpu=free
    def monitor():
        nonlocal minram
        while not stop.wait(0.1) and p.poll() is None:
            try:
                a=ram();minram=min(minram,a)
                if a<1000:reason.append("RAM headroom below 1000 MiB");p.terminate();return
            except Exception:reason.append("RAM monitor failed");p.terminate();return
    def monitor_gpu():
        nonlocal mingpu
        while not stop.wait(0.6) and p.poll() is None:
            try:
                a,t=gpu();mingpu=min(mingpu,a)
                if t>=86 or a<128:reason.append("GPU temperature or headroom limit");p.terminate();return
            except Exception:reason.append("GPU monitor failed");p.terminate();return
    code=1
    with (root/("local-"+tag+".log")).open("xb") as log:
        slot.mark_spawn_attempt()
        p=subprocess.Popen(flags,cwd=str(exe.parent),env=env,stdout=log,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW)
        threads=[threading.Thread(target=f,daemon=True) for f in (monitor,monitor_gpu)]
        for th in threads:th.start()
        try:
            deadline=time.monotonic()+60
            while time.monotonic()<deadline and p.poll() is None:
                try:
                    if request(port,key,"/health").get("status")=="ok":break
                except Exception:pass
                time.sleep(.25)
            else:raise RuntimeError("local server unavailable")
            models=request(port,key,"/v1/models").get("data",[])
            if len(models)!=1 or not models[0].get("id"):raise RuntimeError("Expected one explicitly loaded local model")
            args=[python,str(root/"replay.py"),"--local-port",str(port),"--model",models[0]["id"],"--out",str(root/(("replay-jarvis-" if jarvis else "replay-local-")+tag+".json"))]
            if jarvis:args.append("--jarvis")
            if chat:
                args=[python,str(root/"fast_chat.py"),"--port",str(port),"--model",models[0]["id"]]
                if interactive: args.append("--interactive")
                else: args.extend(["--out",str(root/("chat-bench-"+tag+".json"))])
            if routing:
                args=[python,str(root/("candidate_eval.py" if candidate else "routing_eval.py")),"--port",str(port),"--model",models[0]["id"],"--out",str(root.parent/"benchmarks"/"2026-12-28"/"routing"/(("candidate-" if candidate else "result-")+tag+".json"))]
            if voice:
                args=[python,str(root/"voice_pilot.py"),"--port",str(port),"--model",models[0]["id"],"--asr","zipformer","--input-dir",str(root.parent/"benchmarks"/"2026-12-28"/"voice-speech-105007"),"--out-dir",str(root.parent/"benchmarks"/"2026-12-28"/("voice-e2e-"+tag))]
            r=subprocess.run(args,env=env,cwd=str(root),timeout=None if interactive else 480 if routing else 120)
            code=r.returncode
        except Exception as e:print("LOCAL TEST FAILED:",type(e).__name__,str(e))
        finally:
            stop.set()
            if p.poll() is None:p.terminate()
            try:p.wait(5)
            except subprocess.TimeoutExpired:p.kill();p.wait()
            if p.poll() is None:
                raise RuntimeError("owned model exit not confirmed")
            slot.mark_verified_exit()
            for th in threads:th.join(4)
            print(f"Test server stopped. RAM min={minram} MiB; VRAM free min={mingpu} MiB; watchdog={reason}")
    return code
if __name__=="__main__":sys.exit(main())

