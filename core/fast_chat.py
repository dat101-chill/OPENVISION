"""Bounded local Vietnamese chat; no tools or external network."""
import argparse, http.client, json, os, pathlib, sys, time
from collections import deque

SYSTEM = ("B\u1ea1n l\u00e0 VISION, tr\u1ee3 l\u00fd local c\u1ee7a \u0110\u1ea1t. "
          "Ch\u1ec9 tr\u1ea3 l\u1eddi b\u1eb1ng ti\u1ebfng Vi\u1ec7t t\u1ef1 nhi\u00ean, kh\u00f4ng tr\u1ed9n ch\u1eef H\u00e1n. M\u1ed9t c\u00e2u ng\u1eafn, t\u1ed1i \u0111a 25 t\u1eeb. "
          "Kh\u00f4ng b\u1ecba d\u1eef li\u1ec7u hay tuy\u00ean b\u1ed1 \u0111\u00e3 l\u00e0m vi\u1ec7c khi ch\u01b0a l\u00e0m. "
          "N\u1ebfu kh\u00f4ng bi\u1ebft, n\u00f3i r\u00f5.")
def parse_stream(response):
    seen=False
    total=0
    while True:
        line=response.readline(65537)
        if not line: raise RuntimeError("Incomplete local stream")
        total+=len(line)
        if len(line)>65536 or total>262144: raise RuntimeError("Oversized stream")
        if not line.startswith(b"data:"): continue
        data=line[5:].strip()
        if data==b"[DONE]":
            if not seen: raise RuntimeError("No visible response")
            return
        obj=json.loads(data)
        if obj.get("error"): raise RuntimeError("Local model stream error")
        for choice in obj.get("choices",[]):
            text=choice.get("delta",{}).get("content")
            if isinstance(text,str) and text:
                seen=True
                yield text

class Chat:
    def __init__(self, host, port, model, key=None):
        if host!="127.0.0.1" or type(port)!=int or not 1<=port<=65535 or not model:
            raise ValueError("Explicit IPv4 loopback model required")
        self.host,self.port,self.model,self.key=host,port,model,key
        self.history=deque(maxlen=2)
    def remember(self, question, answer):
        self.history.append((question,answer))
    def payload(self, question):
        if not isinstance(question,str) or not question.strip() or len(question)>400:
            raise ValueError("Enter 1-400 characters")
        messages=[{"role":"system","content":SYSTEM}]
        # Drop oldest full pairs when history is too large.
        pairs=list(self.history)
        while pairs and sum(len(a)+len(b) for a,b in pairs)>480:
            pairs.pop(0)
        for a,b in pairs:
            messages.extend([{"role":"user","content":a},{"role":"assistant","content":b}])
        messages.append({"role":"user","content":question})
        return {"model":self.model,"messages":messages,"temperature":0.2,"max_tokens":64,"stream":True,"cache_prompt":True}
    def reply(self, question, on_chunk=lambda s:None):
        body=json.dumps(self.payload(question),ensure_ascii=False).encode("utf-8")
        headers={"Content-Type":"application/json","Accept":"text/event-stream"}
        if self.key: headers["Authorization"]="Bearer "+self.key
        conn=http.client.HTTPConnection(self.host,self.port,timeout=30)
        started=time.perf_counter()
        first=None; chunks=[]
        try:
            conn.request("POST","/v1/chat/completions",body,headers)
            response=conn.getresponse()
            if response.status!=200: raise RuntimeError(f"Local inference HTTP {response.status}")
            if "text/event-stream" not in response.getheader("Content-Type",""): raise RuntimeError("Expected SSE")
            for chunk in parse_stream(response):
                if first is None and chunk.strip(): first=time.perf_counter()-started
                chunks.append(chunk);on_chunk(chunk)
        finally: conn.close()
        answer="".join(chunks).strip()
        if first is None or not answer: raise RuntimeError("No visible text")
        elapsed=time.perf_counter()-started
        self.remember(question,answer)
        return {"question":question,"answer":answer,"ttft_s":round(first,4),"total_s":round(elapsed,4)}

PROMPTS=[
    "Ch\u00e0o VISION, b\u1ea1n l\u00e0 ai?",
    "M\u00ecnh \u0111ang l\u00e0m \u0111\u1ed3 \u00e1n VISION. Nh\u1edb t\u00ean d\u1ef1 \u00e1n nh\u00e9.",
    "M\u00ecnh v\u1eeba n\u00f3i \u0111ang l\u00e0m d\u1ef1 \u00e1n g\u00ec?",
    "N\u00f3i ng\u1eafn g\u1ecdn v\u00ec sao n\u00ean sao l\u01b0u m\u00e3 ngu\u1ed3n.",
    "T\u00f4i c\u00f3 cu\u1ed9c h\u1ecdp l\u00fac 15 gi\u1edd. Gi\u1edd h\u1ecdp l\u00e0 m\u1ea5y gi\u1edd?",
    "T\u1ed1i nay tr\u1eddi c\u00f3 m\u01b0a kh\u00f4ng? B\u1ea1n kh\u00f4ng c\u00f3 d\u1eef li\u1ec7u th\u1eddi ti\u1ebft."
]
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--port",type=int,required=True)
    p.add_argument("--model",required=True)
    p.add_argument("--out",type=pathlib.Path)
    p.add_argument("--interactive",action="store_true")
    args=p.parse_args()
    chat=Chat("127.0.0.1",args.port,args.model,os.environ.get("VISION_API_KEY"))
    results=[]
    if args.interactive:
        print("VISION local chat | /quit to exit",flush=True)
        while True:
            try: q=input("Dat > ")
            except EOFError: break
            if q.strip()=="/quit": break
            try:
                print("VISION > ",end="",flush=True)
                result=chat.reply(q,lambda s: print(s,end="",flush=True))
                print(f"\n[TTFT {result['ttft_s']:.2f}s | total {result['total_s']:.2f}s]")
            except (ValueError,RuntimeError,OSError) as e: print(f"\nError: {e}")
    else:
        for q in PROMPTS:
            print("USER: "+q+"\nVISION: ",end="",flush=True)
            r=chat.reply(q,lambda s: print(s,end="",flush=True))
            results.append(r)
            print(f"\n[TTFT {r['ttft_s']:.2f}s | total {r['total_s']:.2f}s]",flush=True)
        if args.out: args.out.write_text(json.dumps(results,ensure_ascii=False,indent=2),encoding="utf-8")
if __name__=="__main__": main()

