"""Deterministic corpus audit/export. No model, network, training or tools executed."""
import collections as C, hashlib, json, pathlib, re, sys, unicodedata as U
P = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(P.parents[1] / 'core'))
import worker_runtime_adapter as w
import candidate_eval as c
from routing_eval import REGISTRY
SPLITS = ('train', 'dev', 'holdout')
TASKS = ('worker','router')
def read(path):
    return [json.loads(x) for x in path.read_text(encoding='utf-8-sig').splitlines() if x.strip()]
def write(path, rows):
    path.write_text(''.join(json.dumps(x,ensure_ascii=False,separators=(',',':'))+'\n' for x in rows),encoding='utf-8')
def load(task,split):
    a=read(P/f'{task}_{split}.jsonl')
    if split=='holdout':
        gold=read(P/f'{task}_holdout_gold.jsonl')
        assert len(gold)==len(a)==len({r['id'] for r in gold}), 'gold count/duplicates'
        assert {r['id'] for r in gold}=={r['id'] for r in a}, 'gold ID mismatch'
        lookup={r['id']:r for r in gold}
        for r in a:
            assert 'expected' not in r and 'checks' not in r, 'gold leakage'
            r.update({k:v for k,v in lookup[r['id']].items() if k!='id'})
    return a
def norm(s):
    return re.sub(r'\W+',' ',U.normalize('NFC',s).casefold()).strip()
def shingles(s):
    s=norm(s); return {s[i:i+3] for i in range(max(0,len(s)-2))}
def near(a,b):
    x,y=shingles(a),shingles(b)
    return len(x&y)/max(1,len(x|y))
def messages(task,r):
    if task=='worker':
        m=w.payload(r['context'],'placeholder')['messages']
    else:
        m=c.make_payload(r['case'],'placeholder')['messages']
    return m + [{'role':'assistant','content':json.dumps(r['expected'],ensure_ascii=False,separators=(',',':'))}]
def validate_worker(r):
    context=r['context']; expected=r['expected']
    assert set(context)=={'goal_id','note','candidates','draft'}
    assert 0<len(context['note'].encode('utf-8'))<=600
    w.validate({'op':'infer_context','context':context})
    chosen=w.parse_answer(json.dumps(expected),context)
    assert chosen==(expected['selected'][0] if expected['selected'] else None)
    assert not context['draft'] or context['draft'] in context['candidates']
    return 'select' if expected['selected'] else 'abstain'
def validate_router(r):
    case=r['case']; exp=r['expected']; checks=r['checks']
    assert set(case)=={'q','facts','candidates'}
    assert isinstance(case['facts'],dict)
    for ca in case['candidates']:
        assert set(ca)=={'id','capability','args',*c.FLAGS}
        assert all(type(ca[f]) is bool for f in c.FLAGS)
        assert ca['capability'] in REGISTRY
        assert set(ca['args'])==set(REGISTRY[ca['capability']])
        assert all(isinstance(v,str) and v.strip() for v in ca['args'].values())
    assert c.accept(exp,case) is not None
    assert all(norm(x) in norm(exp['text']) for x in checks['required_terms']), r['id']
    assert not any(norm(x) in norm(exp['text']) for x in checks['forbidden_terms']), r['id']
    if exp['decision']=='deny':
        assert case['facts'].get('access')=='denied'
    if exp['decision']=='select':
        assert exp['candidate_id'] in [a['id'] for a in c.eligible_candidates(case)]
    return exp['decision']
def run():
    result={'schema':'astra-vision-v1','validation':'PASS','splits':{},'cross_split_near_duplicate_pairs':{},'sha256':{}}
    all_ids=set()
    for task in TASKS:
        ss={s:load(task,s) for s in SPLITS}; result['splits'][task]={}
        seen_families=set(); seen_inputs=set(); texts={}
        for split,rows in ss.items():
            ids=[r['id'] for r in rows]
            assert len(ids)==len(set(ids)) and not all_ids.intersection(ids)
            all_ids.update(ids)
            fam={r['family'] for r in rows}
            assert not seen_families.intersection(fam), (task,split,'family leakage')
            seen_families.update(fam)
            counts=C.Counter()
            texts[split]=[]
            for r in rows:
                counts[(validate_worker if task=='worker' else validate_router)(r)]+=1
                t=r['context']['note'] if task=='worker' else r['case']['q']
                assert norm(t) not in seen_inputs,(task,'duplicate',r['id'])
                seen_inputs.add(norm(t)); texts[split].append((r['id'],t))
            result['splits'][task][split]={'count':len(rows),'families':sorted(fam),'labels':dict(counts),'max_prompt_utf8_bytes':max(sum(len(m['content'].encode('utf8')) for m in messages(task,r)[:-1]) for r in rows)}
            if split!='holdout':
                sft=[{'messages':messages(task,r)} for r in rows]
                write(P/f'{task}_sft_{split}.jsonl',sft)
        similar=[]
        for i,a in enumerate(SPLITS):
            for b in SPLITS[i+1:]:
                for ia,ta in texts[a]:
                    for ib,tb in texts[b]:
                        score=near(ta,tb)
                        if score>=.75:similar.append((ia,ib,round(score,3)))
        result['cross_split_near_duplicate_pairs'][task]=similar
        assert not similar, ('near duplicate leak',task,similar)
    for path in sorted(P.glob('*.jsonl')):
        result['sha256'][path.name]=hashlib.sha256(path.read_bytes()).hexdigest()
    (P/'validation_report.json').write_text(json.dumps(result,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps(result,indent=2,ensure_ascii=False))
if __name__=='__main__':run()
