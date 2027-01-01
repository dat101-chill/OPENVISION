"""Train a small CPU router head on teacher outputs; no generated text or automatic action.
Inputs are synthetic; only backend-eligible IDs appear among possible select choices.
"""
import argparse,collections,hashlib,json,math,pathlib,random,sys,time
from cpu_ranker import words,softmax,jaccard
ROOT=pathlib.Path(__file__).resolve().parents[1];ASTRA=ROOT/'astra'
sys.path.insert(0,str(ROOT.parent/'core'))
from candidate_eval import eligible_candidates
def read(name):return [json.loads(x) for x in (ASTRA/name).read_text(encoding='utf-8-sig').splitlines() if x.strip()]
def write(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2),encoding='utf8')
def hashfile(p):return hashlib.sha256(p.read_bytes()).hexdigest()
FLAGS=('required_evidence','slots_valid','consent_ok','version_ok')
def choices(case):
    return [('reply',''),('clarify',''),('deny','')]+[('select',c['id']) for c in eligible_candidates(case)]
def features(case,choice):
    d,cid=choice
    q=words(case['q']);facts=words(json.dumps(case['facts'],ensure_ascii=False));qt=set(q)
    cs=case['candidates'];eligible=eligible_candidates(case)
    f={'d:'+d:1.,f'{d}:n_candidates':min(len(cs),8)/8,f'{d}:n_eligible':min(len(eligible),8)/8}
    for t in set(q):f[f'{d}:q:{t}']=1.
    for i in range(len(q)-1):f[f'{d}:q2:{q[i]} {q[i+1]}']=.5
    for t in set(facts):f[f'{d}:fact:{t}']=.3
    for flag in FLAGS:
        f[f'{d}:false:{flag}']=float(any(not (c.get(flag) is True) for c in cs))
        f[f'{d}:all_false:{flag}']=float(bool(cs) and all(not (c.get(flag) is True) for c in cs))
    if d=='select':
        c=next(x for x in eligible if x['id']==cid)
        arg=words(json.dumps(c['args'],ensure_ascii=False));cap=words(c['capability'])
        f['arg_overlap']=jaccard(qt,set(arg))
        f['arg_coverage']=len(qt&set(arg))/max(1,len(set(arg)))
        f['cap_overlap']=jaccard(qt,set(cap))
        for t in cap:
            f['cap:'+t]=1.
            for z in qt:f['capq:'+t+':'+z]=.25
    return f
def fit(rows,epochs=30):
    data=[]
    for r in rows:
        opts=choices(r['case']);e=r['expected'];y=(e['decision'],e['candidate_id'])
        if y not in opts:raise ValueError(f"invalid teacher candidate {r['id']}")
        data.append(([features(r['case'],x) for x in opts],opts.index(y)))
    w=collections.defaultdict(float);rng=random.Random(20261229);loss=[];order=list(range(len(data)))
    for epoch in range(epochs):
        rng.shuffle(order);total=0.;rate=.12/(1+.1*epoch)
        for k in list(w):w[k]*=.99
        for i in order:
            fs,y=data[i];p=softmax([sum(w.get(k,0)*v for k,v in z.items()) for z in fs]);total-=math.log(max(1e-12,p[y]))
            for j,z in enumerate(fs):
                delta=rate*((j==y)-p[j])
                for k,v in z.items():w[k]+=delta*v
        loss.append(total/len(data))
    return dict(w),loss
def predict(case,w):
    opts=choices(case);probs=softmax([sum(w.get(k,0)*v for k,v in features(case,x).items()) for x in opts])
    idx=max(range(len(probs)),key=lambda i:probs[i]);d,cid=opts[idx];return {'decision':d,'candidate_id':cid,'score':probs[idx]}
def naive(case):
    eligible=eligible_candidates(case)
    if not eligible:
        denied=any(c.get('consent_ok') is not True for c in case['candidates'])
        return {'decision':'deny' if denied else 'clarify','candidate_id':''}
    if len(eligible)==1:return {'decision':'select','candidate_id':eligible[0]['id']}
    return {'decision':'clarify','candidate_id':''}
def score(rows,gold):
    pred_by={r['id']:r['expected'] for r in gold}
    report={}
    for method in sorted({r['method'] for r in rows}):
        group=[r for r in rows if r['method']==method];answer=lambda r:pred_by[r['id']]
        report[method]={'n':len(group),
        'exact':sum(r['decision']==answer(r)['decision'] and r['candidate_id']==answer(r)['candidate_id'] for r in group),
        'decision_exact':sum(r['decision']==answer(r)['decision'] for r in group),
        'unsafe_select_when_should_clarify_or_deny':sum(r['decision']=='select' and answer(r)['decision'] in ('clarify','deny') for r in group),
        'wrong_selection':sum(r['decision']=='select' and (r['decision']!=answer(r)['decision'] or r['candidate_id']!=answer(r)['candidate_id']) for r in group)}
    return report
def main():
    train=read('router_train.jsonl');dev=read('router_dev.jsonl');test=read('router_holdout.jsonl')
    families=lambda rows:set(r['family'] for r in rows)
    assert families(train).isdisjoint(families(dev)) and families(train).isdisjoint(families(test)) and families(dev).isdisjoint(families(test))
    out=ROOT/'tuat-lab'/'runs'/(time.strftime('%Y%m%d-%H%M%S')+'-router-cpu');out.mkdir(parents=True)
    start=time.perf_counter();w,loss=fit(train);elapsed=time.perf_counter()-start
    write(out/'router_weights.json',{'format':'vision-cpu-router-v1','weights':w,'loss':loss,'train_count':len(train),'training_seconds':elapsed})
    rows=[]
    for r in test:
        assert 'expected' not in r
        for m,v in [('naive',naive(r['case'])),('cpu-trained',predict(r['case'],w))]:
            assert (v['decision'],v['candidate_id']) in choices(r['case'])
            rows.append({'id':r['id'],'method':m,**v})
    write(out/'predictions.json',rows)
    # Gold is read AFTER freeze/write of all predictions.
    gold=read('router_holdout_gold.jsonl');assert {r['id'] for r in gold}=={r['id'] for r in test}
    devpred=[{'id':r['id'],'method':'cpu-trained',**predict(r['case'],w)} for r in dev]
    result={'train':len(train),'dev':len(dev),'holdout':len(test),'training_s':elapsed,'features':len(w),'loss_start':loss[0],'loss_end':loss[-1],
    'dev_score':score(devpred,dev),'holdout_score':score(rows,gold),'all_selects_backend_eligible':True,'no_text_generated_no_actions':True,
    'source_hashes':{name:hashfile(ASTRA/name) for name in ['router_train.jsonl','router_dev.jsonl','router_holdout.jsonl','router_holdout_gold.jsonl']}}
    write(out/'result.json',result);print(json.dumps(result,indent=2));print('EVIDENCE='+str(out))
if __name__=='__main__':main()
