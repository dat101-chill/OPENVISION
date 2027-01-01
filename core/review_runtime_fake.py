# TEST ONLY. No GPU, network, tools, or database access.
import json
import os
import subprocess
import sys
import time

def emit(header, body):
    sys.stdout.buffer.write(json.dumps({"header": header, "body": body}, separators=(",", ":")).encode() + b"\n")
    sys.stdout.buffer.flush()

case = sys.argv[1] if len(sys.argv) == 2 else "normal"
if case == "die_start":
    sys.exit(7)
model = None
try:
    for raw in sys.stdin.buffer:
        request = json.loads(raw)
        h = request["header"]
        op = h["op"]
        if h["adapter_pid"] != os.getpid() or "VISION_API_TOKEN" in os.environ:
            sys.exit(8)
        if op == "preflight":
            body = {"kind":"resources","pid":0,"ram_free_mib":4499 if case=="cold_low" else 8192,
                    "vram_free_mib":4096,"gpu_temp_c":42}
        elif op == "load":
            if case == "die_load": sys.exit(7)
            model = subprocess.Popen([sys.executable,"-I","-S","-c","import time;time.sleep(90)"],
                                     stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            body = {"kind":"ready","pid":model.pid}
        elif op == "warm":
            body = {"kind":"resources","pid":model.pid,"ram_free_mib":1199 if case=="warm_low" else 6000,
                    "vram_free_mib":1024,"gpu_temp_c":48}
        elif op == "infer_review_v2":
            if case == "die_infer": sys.exit(7)
            if case in ("slow_infer","timed_out"): time.sleep(20)
            if case == "context_limit":
                emit(h,{"kind":"error","code":"context_too_large"})
                sys.exit(1)
            c = request["context"]
            matches = [(i,x) for i,x in enumerate(c["candidates"]) if x in c["note"].split()]
            proposal = {"selected":[],"evidence_ids":["g1"],"reason_code":"ambiguous"}
            if len(matches)==1:
                i,x=matches[0]; proposal={"selected":[x],"evidence_ids":["g1","b"+str(i+1)],"reason_code":"note_match"}
            if case == "invented":
                proposal={"selected":["not-a-candidate"],"evidence_ids":["g1","b1"],"reason_code":"note_match"}
            body = {"kind":"proposal","pid":model.pid,"result":proposal,"prompt_tokens":30,"completion_tokens":20}
            if case == "bad_session": h["session_epoch"]="0"*32
            if case == "bad_request": h["request_id"]="bad"
            if case == "wrong_fence": h["fence"] += 1
            if case == "wrong_generation": h["generation"] += 1
            if case == "wrong_snapshot": h["snapshot_hash"]="0"*64
            if case == "bad_pid": body["pid"]=model.pid+1
            if case == "foreign_pid": body["pid"]=os.getpid()
            if case == "malformed":
                sys.stdout.buffer.write(b"{\n");sys.stdout.buffer.flush();sys.exit(7)
            if case == "oversized":
                sys.stdout.buffer.write(b"x"*65536+b"\n");sys.stdout.buffer.flush();sys.exit(7)
            if case == "extra":
                sys.stdout.buffer.write(json.dumps({"header":h,"body":body}).encode()+b"\n{}\n");sys.stdout.buffer.flush();continue
        elif op == "stop":
            if case == "die_stop": sys.exit(7)
            model.terminate(); model.wait(2)
            body={"kind":"stopped","pid":model.pid,"min_ram_mib":6000,"min_vram_mib":1024,"max_gpu_temp_c":48}
        else: sys.exit(9)
        emit(h,body)
        if op=="stop":
            if case=="extra_after_stop":
                time.sleep(.08);sys.stdout.buffer.write(b"extra\n");sys.stdout.buffer.flush()
            break
finally:
    if model is not None and model.poll() is None:
        model.terminate();model.wait(2)
