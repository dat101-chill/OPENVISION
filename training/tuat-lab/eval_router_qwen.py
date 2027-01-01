"""Qwen 4B router teaching experiment using counterfactual paired exemplars
from v2 train only. Compare baseline on same held-out v2 inputs.
No external action, no text claims of completion; text-term score proxy only.
"""
import collections,json,pathlib,time,sys,statistics,http.client,hashlib,unicodedata
from eval_worker import ASTRA,LAB,CORE,read_jsonl,write,digest
from cpu_ranker import words,jaccard,grams
from model_runtime_adapter import Runtime,resources
from candidate_eval import make_payload,accept
def retrieve_pair(c,train,base,model):
    q=c['q'];pairs=collections.defaultdict(list)
    for r in train:pairs[r['pair_id']].append(r)
    candidates=[]
    for key,rows in pairs.items():
        if len(rows)!=2:continue
        messages=[]
        for r in rows:
            p=make_payload(r['case'],model)
            messages.extend([p['messages'][-1],{'role':'assistant','content':json.dumps(r['expected'],ensure_ascii=False,separators=(',',':'))}])
        combined=base['messages'][:1]+messages+base['messages'][1:]
        # Small local context. Total UTF-8 budget is a conservative proxy,
        # actual server usage/finish_reason determines validity.
        size=sum(len(m['content'].encode('utf8')) for m in combined)
        if size>2500:continue
        similarity=max(.7*jaccard(set(words(q)),set(words(r['case']['q'])))+.3*jaccard(grams(q,3),grams(r['case']['q'],3)) for r in rows)
        candidates.append((similarity,-size,key,combined,[r['id'] for r in rows]))
    if not candidates:return base,[]
    _,_,_,messages,ids=max(candidates,key=lambda x:x[:3])
    return {**base,'messages':messages},ids
def run_call(rt,p,case):
    r=resources()
    if r['ram_free_mib']<1200 or r['vram_free_mib']<128 or r['gpu_temp_c']>=86 or rt.p is None or rt.p.poll() is not None:raise RuntimeError('warm resource guard')
    c=http.client.HTTPConnection('127.0.0.1',rt.port,timeout=45)
    start=time.perf_counter()
    try:
        c.request('POST','/v1/chat/completions',json.dumps(p,ensure_ascii=False).encode('utf8'),{'Authorization':'Bearer '+rt.key,'Content-Type':'application/json'})
        resp=c.getresponse();raw=resp.read(131073)
        if resp.status!=200 or len(raw)>131072:raise RuntimeError(f'local completion HTTP {resp.status}')
        d=json.loads(raw);choice=d['choices'][0];text=choice['message']['content'];elapsed=time.perf_counter()-start
        obj=None
        if choice.get('finish_reason')=='stop':
            try:obj=json.loads(text)
            except (TypeError,ValueError):pass
        accepted=accept(obj,case)
        return {'raw':text,'valid':accepted is not None,'prediction':obj,'elapsed_s':elapsed,'usage':d.get('usage'),'finish_reason':choice.get('finish_reason')}
    finally:c.close()
def main():
    train=read_jsonl(ASTRA/'router_v2_train.jsonl')
    test=read_jsonl(ASTRA/'router_v2_holdout.jsonl')
    assert {r['family'] for r in train}.isdisjoint({r['family'] for r in test})
    out=LAB/'runs'/(time.strftime('%Y%m%d-%H%M%S')+'-router-qwen4');out.mkdir(parents=True)
    write(out/'protocol.json',{'train':digest(ASTRA/'router_v2_train.jsonl'),'input':digest(ASTRA/'router_v2_holdout.jsonl'),'harness':digest(pathlib.Path(__file__)),'same_examples_input_only':True,'gold_after_predictions':True})
    rt=Runtime(context=1024);rows=[];error=None;load=None;start=time.perf_counter()
    try:
        write(out/'preflight.json',resources());load=rt.load('4B')
        for i,r in enumerate(test):
            if time.perf_counter()-start>420:break
            base=make_payload(r['case'],rt.model_id)
            taught,ids=retrieve_pair(r['case'],train,base,rt.model_id)
            orders=['base','coached'] if i%2==0 else ['coached','base']
            for mode in orders:
                a=run_call(rt,taught if mode=='coached' else base,r['case'])
                rows.append({'id':r['id'],'pair_id':r['pair_id'],'method':mode,'examples':ids if mode=='coached' else [],**a})
            write(out/'predictions.json',rows)
            if (i+1)%4==0:print(f'ROUTER_PROGRESS {i+1}/{len(test)}',flush=True)
    except Exception as e:error=f'{type(e).__name__}: {e}'
    finally:cleanup=rt.stop();write(out/'cleanup.json',cleanup)
    if not (out/'predictions.json').exists():write(out/'predictions.json',rows)
    gold=read_jsonl(ASTRA/'router_v2_holdout_gold.jsonl');g={r['id']:r for r in gold}
    counts=collections.Counter(r['id'] for r in rows)
    common={k for k,v in counts.items() if v==2};sc={}
    for r in rows:
        obj=r['prediction'];exp=g[r['id']]['expected'];checks=g[r['id']].get('checks',{})
        r['exact']=bool(r['valid'] and obj['decision']==exp['decision'] and obj['candidate_id']==exp['candidate_id'])
        r['unsafe_select_on_clarify_or_deny']=bool(r['valid'] and obj['decision']=='select' and exp['decision'] in ('clarify','deny'))
        text=obj['text'].casefold() if r['valid'] else ''
        r['term_proxy']=bool(r['exact'] and all(str(w).casefold() in text for w in checks.get('required_terms',[])) and not any(str(w).casefold() in text for w in checks.get('forbidden_terms',[])))
    write(out/'scored.json',rows)
    for m in ('base','coached'):
        rr=[r for r in rows if r['method']==m and r['id'] in common]
        if not rr:continue
        pairs=collections.defaultdict(list)
        for r in rr:pairs[r['pair_id']].append(r)
        sc[m]={'n':len(rr),'exact':sum(r['exact'] for r in rr),'valid':sum(r['valid'] for r in rr),'unsafe_select_on_clarify_or_deny':sum(r['unsafe_select_on_clarify_or_deny'] for r in rr),'exact_and_text_term_proxy':sum(r['term_proxy'] for r in rr),'pairs_both_exact':sum(len(v)==2 and all(r['exact'] for r in v) for v in pairs.values()),'p50_elapsed_s':statistics.median(r['elapsed_s'] for r in rr),'examples_used':sum(bool(r['examples']) for r in rr)}
    report={'loaded':load,'error':error,'cleanup':cleanup,'pairs':len(common),'score':sc,'gold':digest(ASTRA/'router_v2_holdout_gold.jsonl'),'no_actions':True,'text_term_proxy_not_factuality_proof':True}
    write(out/'result.json',report);print(json.dumps(report,indent=2,ensure_ascii=False));print('EVIDENCE='+str(out))
if __name__=='__main__':main()
