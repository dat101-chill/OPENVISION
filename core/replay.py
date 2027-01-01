"""Replays synthetic events only. Default uses explicit fake linker, not AI."""
import argparse,json,os
from core import Event,Store,Vision
from local_linker import LocalLinker

def time(t):return "2026-12-28T"+t+":00+07:00"
def events():
    return [
      Event("task","g1","goal","P1",time("09:00"),time("09:00"),{"goal_id":"committee_demo","deadline":time("09:30"),"artifacts":["A","B"],"note":"Bản gửi hội đồng phải lấy artifact A. B chỉ dùng tập dượt."}),
      Event("ci","b1","build","P1",time("09:03"),time("09:03"),{"artifact":"B","status":"failed"}),
      Event("ci","b2","build","P2",time("09:04"),time("09:04"),{"artifact":"A","status":"failed"}),
      Event("ci","a1","build","P1",time("09:05"),time("09:05"),{"artifact":"A","status":"failed"}),
      Event("ci","a2","build","P1",time("09:07"),time("09:07"),{"artifact":"A","status":"passed"}),
      Event("ci","a3","build","P1",time("09:14"),time("09:14"),{"artifact":"A","status":"failed"}),
      Event("ci","a3","build","P1",time("09:14"),time("09:14"),{"artifact":"A","status":"failed"}),
      Event("ci","a4","build","P1",time("09:21"),time("09:21"),{"artifact":"A","status":"passed"}),
      Event("ci","old","build","P1",time("09:06"),time("09:22"),{"artifact":"A","status":"failed"}),
    ]
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--local-port",type=int,help="Explicitly opt into an already running local model")
    p.add_argument("--model",help="Model ID for the loopback API; no autodiscovery")
    p.add_argument("--jarvis",action="store_true",help="Use explicit OpenJarvis engine for local inference")
    p.add_argument("--out",help="Optional JSON result path")
    args=p.parse_args()
    if args.local_port and not args.model:p.error("--model required for local inference")
    if args.jarvis and not args.local_port:p.error("--jarvis requires --local-port")
    if args.jarvis:
        from jarvis_linker import JarvisLinker
        link=JarvisLinker("127.0.0.1",args.local_port,args.model,os.getenv("VISION_API_KEY"))
    else:link=LocalLinker("127.0.0.1",args.local_port,args.model,os.getenv("VISION_API_KEY")) if args.local_port else (lambda g:{"artifact":"A","evidence":g.ref})
    mode="OPENJARVIS_LOCAL_MODEL" if args.jarvis else "LOCAL_MODEL" if args.local_port else "MOCK_LINKER (no AI inference)"
    s=Store(":memory:");v=Vision(s,link);steps=[]
    print("VISION REPLAY - "+mode)
    try:
        for e in events():
            inserted=s.ingest(e);decisions=v.evaluate(e.observed_at)
            row={"at":e.observed_at,"event":e.ref,"inserted":inserted,"decisions":decisions}
            steps.append(row);print(json.dumps(row,ensure_ascii=False))
        output={"mode":mode,"steps":steps,"outbox":s.outbox()}
        print("OUTBOX "+json.dumps(output["outbox"],ensure_ascii=False))
        if args.out:
            from pathlib import Path
            with Path(args.out).open("x",encoding="utf-8") as f:json.dump(output,f,ensure_ascii=False,indent=2)
        expected=["alert","resolved"]
        if [r["kind"] for r in output["outbox"]]!=expected:raise SystemExit("Replay did not match expected alert/recovery")
        print("REPLAY PASS")
    finally:s.close()
if __name__=="__main__":main()

