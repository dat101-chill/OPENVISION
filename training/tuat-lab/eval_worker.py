"""Astra worker semantic pilot. Frozen training+dev, independent holdout.
Train CPU head or evaluate frozen Qwen with/without train-only demonstrations.
Only synthetic inputs; inference via private loopback owned runtime, no tools.
"""
from __future__ import annotations
import argparse,json,hashlib,pathlib,time,statistics,sys,http.client,random,collections
from cpu_ranker import fit,select,lexical_baseline,metrics,words,grams,jaccard
ROOT=pathlib.Path(__file__).resolve().parents[1]
ASTRA=ROOT/'astra'; LAB=ROOT/'tuat-lab'
CORE=ROOT.parent/'core'
sys.path.insert(0,str(CORE))
def read_jsonl(path):
    return [json.loads(x) for x in path.read_text(encoding='utf-8-sig').splitlines() if x.strip()]
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
def write(path,obj):
    path.write_text(json.dumps(obj,ensure_ascii=False,indent=2),encoding='utf-8')
def read_inputs():
    train=read_jsonl(ASTRA/'worker_train.jsonl');test=read_jsonl(ASTRA/'worker_holdout.jsonl')
    from worker_runtime_adapter import validate,parse_answer
    ids=set()
    for row in train+test:
        assert row['id'] not in ids;ids.add(row['id'])
        validate({'op':'infer_context','context':row['context']})
        if row in train:
            parse_answer(json.dumps(row['expected']),row['context'])
        else:
            assert 'expected' not in row
    assert set(x['family'] for x in train).isdisjoint(x['family'] for x in test)
    return train,test
def split_dev(train):
    # Predeclared deterministic family split, not response/label stratification.
    fam=sorted({r['family'] for r in train},key=lambda z:hashlib.sha256(('astra-dev:'+z).encode()).digest())
    n=max(1,len(fam)//5)
    if len(fam)<2:raise ValueError('need two distinct training families')
    devfamilies=set(fam[:n])
    return ([r for r in train if r['family'] not in devfamilies],
            [r for r in train if r['family'] in devfamilies])
def retrieval_score(ctx,ex):
    q=ctx['note'];x=ex['context']['note']
    return .7*jaccard(set(words(q)),set(words(x)))+.3*jaccard(grams(q,3),grams(x,3))
def examples_for(ctx,train):
    # One short positive example and one abstention exemplar, from train only.
    # Exact same retrieval policy for every test. No gold labels for test.
    pool=[r for r in train if len(json.dumps(r['context'],ensure_ascii=False).encode('utf8'))<=430]
    chosen=[]
    for nonempty in [True,False]:
        cand=[r for r in pool if bool(r['expected']['selected'])==nonempty]
        if cand:
            chosen.append(max(cand,key=lambda r:(retrieval_score(ctx,r),r['id'])))
    return chosen
def coach_payload(ctx,model,train):
    from worker_runtime_adapter import payload
    p=payload(ctx,model)
    samples=examples_for(ctx,train)
    extra=[]
    for r in samples:
        extra += [{'role':'user','content':json.dumps(r['context'],ensure_ascii=False,separators=(',',':'))},
                  {'role':'assistant','content':json.dumps(r['expected'],ensure_ascii=False,separators=(',',':'))}]
    p['messages']=p['messages'][:1]+extra+p['messages'][1:]
    return p,[r['id'] for r in samples]
def model_call(rt,p,ctx):
    from worker_runtime_adapter import parse_answer
    from model_runtime_adapter import resources
    start_total=time.perf_counter()
    r=resources()
    if (r['ram_free_mib']<1200 or r['vram_free_mib']<128 or r['gpu_temp_c']>=86
        or rt.p is None or rt.p.poll() is not None):
        raise RuntimeError('warm resource/owned runtime guard')
    c=http.client.HTTPConnection('127.0.0.1',rt.port,timeout=45)
    start=time.perf_counter()
    try:
        c.request('POST','/v1/chat/completions',json.dumps(p,ensure_ascii=False).encode('utf8'),{'Authorization':'Bearer '+rt.key,'Content-Type':'application/json'})
        resp=c.getresponse();raw=resp.read(131073)
        if resp.status!=200 or len(raw)>131072:raise RuntimeError(f'local completion HTTP {resp.status}')
        d=json.loads(raw);choice=d['choices'][0];text=choice['message']['content']
        elapsed=time.perf_counter()-start
        if choice.get('finish_reason')!='stop':
            return {'predicted':None,'valid':False,'elapsed_s':elapsed,'total_s':time.perf_counter()-start_total,'finish_reason':choice.get('finish_reason'),'usage':d.get('usage')}
        try:
            selected=parse_answer(text,ctx);valid=True
            selected=[] if selected is None else [selected]
        except Exception:selected=None;valid=False
        return {'predicted':selected,'valid':valid,'elapsed_s':elapsed,'total_s':time.perf_counter()-start_total,'usage':d.get('usage'),'raw':text}
    finally:c.close()
def score_rows(rows,test):
    gold=read_jsonl(ASTRA/'worker_holdout_gold.jsonl')
    by={r['id']:r['expected']['selected'] for r in gold}
    assert set(by)==set(r['id'] for r in test)
    joined=[]
    for row in rows:
        joined.append({**row,'expected':by[row['id']]})
    methods=sorted({r['method'] for r in joined});summary={}
    for m in methods:
        cases=[r for r in joined if r['method']==m];valid=[r for r in cases if r.get('valid',True)]
        # invalid is a failure, never silently counted as abstention.
        exact=sum(r['expected']==r['predicted'] and r.get('valid',True) for r in cases)
        s={'n':len(cases),'contract_valid':len(valid),'exact':exact,'true_nonempty':sum(bool(r['expected']) for r in cases),
           'false_select_on_abstain':sum(not r['expected'] and bool(r['predicted']) for r in cases),
           'false_abstain':sum(bool(r['expected']) and r['predicted']==[] for r in cases),
           'wrong_nonempty':sum(bool(r['expected']) and bool(r['predicted']) and r['expected']!=r['predicted'] for r in cases),
           'p50_elapsed_s':round(statistics.median(r['elapsed_s'] for r in cases),5)}
        summary[m]=s
    return joined,summary
def cpu_eval(train,test,out):
    fitrows=train;dev=read_jsonl(ASTRA/'worker_dev.jsonl')
    assert set(r['family'] for r in fitrows).isdisjoint(r['family'] for r in dev)
    assert set(r['family'] for r in test).isdisjoint(r['family'] for r in dev)
    st=time.perf_counter();w,l=fit([(r['context'],r['expected']['selected']) for r in fitrows])
    train_sec=time.perf_counter()-st
    write(out/'cpu_weights.json',{'format':'vision-listwise-ranker-v1','weights':w,'seed':20261229,'loss':l,'train_count':len(fitrows),'dev_count':len(dev),'training_seconds':train_sec})
    write(out/'dev_summary.json',metrics([{'expected':r['expected']['selected'],'predicted':select(w,r['context'])[0]} for r in dev]))
    result=[]
    for r in test:
        for m in ['lexical','cpu-trained']:
            start=time.perf_counter()
            if m=='lexical':v=lexical_baseline(r['context']);confidence=None
            else:v,confidence=select(w,r['context'])
            result.append({'id':r['id'],'method':m,'predicted':v,'valid':True,'confidence':confidence,'elapsed_s':time.perf_counter()-start})
    write(out/'predictions.json',result)
    return {'train_rows':len(fitrows),'dev_rows':len(dev),'training_seconds':round(train_sec,3),'features':len(w),'loss_first':l[0],'loss_last':l[-1],'weights_unchanged_qwen':True}
def qwen_eval(train,test,out,model,budget):
    from model_runtime_adapter import Runtime,resources
    from worker_runtime_adapter import payload
    rt=Runtime(context=1024);rows=[];start=time.perf_counter();load=None;error=None
    try:
        pre=resources();write(out/'preflight.json',pre)
        load=rt.load(model)
        for i,r in enumerate(test):
            if time.perf_counter()-start>budget:break
            orders=['base','coached'] if i%2==0 else ['coached','base']
            for mode in orders:
                if mode=='coached':p,ids=coach_payload(r['context'],rt.model_id,train)
                else:p,ids=payload(r['context'],rt.model_id),[]
                a=model_call(rt,p,r['context'])
                rows.append({'id':r['id'],'method':model+'-'+mode,'examples':ids,**a})
            write(out/'predictions.json',rows)
            if (i+1)%6==0:print(f'PAIRED_PROGRESS {i+1}/{len(test)}',flush=True)
    except Exception as ex:
        error=f'{type(ex).__name__}: {ex}'
    finally:
        cleanup=rt.stop();write(out/'cleanup.json',cleanup)
    if not (out/'predictions.json').exists():write(out/'predictions.json',rows)
    return {'loaded':load,'error':error,'paired_complete':len(rows)//2,'expected_pairs':len(test),'seconds':round(time.perf_counter()-start,3),'cleanup':cleanup}
def main():
    p=argparse.ArgumentParser();p.add_argument('mode',choices=['cpu','qwen']);p.add_argument('--model',choices=['4B','8B'],default='4B');p.add_argument('--budget-s',type=int,default=420);a=p.parse_args()
    train,test=read_inputs();out=LAB/'runs'/(time.strftime('%Y%m%d-%H%M%S')+'-'+a.mode+'-'+a.model);out.mkdir(parents=True,exist_ok=False)
    write(out/'protocol.json',{'train_hash':digest(ASTRA/'worker_train.jsonl'),'holdout_input_hash':digest(ASTRA/'worker_holdout.jsonl'),'dev_hash':digest(ASTRA/'worker_dev.jsonl'),'harness_sha256':digest(pathlib.Path(__file__)),'train_rows':len(train),'holdout_rows':len(test),'random_seed':20261229,'mode':a.mode,'candidate_only_no_actions':True,'gold_read_after_predictions':True})
    run=cpu_eval(train,test,out) if a.mode=='cpu' else qwen_eval(train,test,out,a.model,a.budget_s)
    rows=json.loads((out/'predictions.json').read_text(encoding='utf8'))
    joined,score=score_rows(rows,test);write(out/'scored.json',joined)
    # For Qwen true paired comparison, score only common IDs.
    if a.mode=='qwen' and rows:
        counts=collections.Counter(r['id'] for r in rows)
        _,pair=score_rows([r for r in rows if counts[r['id']]==2],test)
    else:pair={}
    report={'run':run,'score':score,'paired_score':pair,'gold_sha256':digest(ASTRA/'worker_holdout_gold.jsonl')}
    write(out/'result.json',report);print(json.dumps(report,ensure_ascii=False,indent=2));print('EVIDENCE='+str(out))
if __name__=='__main__':main()
