"""Fresh counterfactual gate eval. Gate policy locked before seeing challenge:
CPU head may only abstain (defer/clarify); otherwise frozen Qwen coached
chooses candidate. No CPU-selected ID accepted; no execution.
"""
import collections,hashlib,json,pathlib,statistics,time
from eval_worker import ASTRA,LAB,read_jsonl,write,digest,qwen_eval
from cpu_ranker import select
from worker_runtime_adapter import validate
def main():
    train=read_jsonl(ASTRA/'worker_train.jsonl')
    test=read_jsonl(ASTRA/'worker_challenge.jsonl')
    assert set(r['family'] for r in train).isdisjoint(r['family'] for r in test)
    for r in test:
        assert 'expected' not in r
        validate({'op':'infer_context','context':r['context']})
    p=LAB/'runs'/'20261229-093137-cpu-4B'/'cpu_weights.json'
    weights=json.loads(p.read_text(encoding='utf8'))['weights']
    out=LAB/'runs'/(time.strftime('%Y%m%d-%H%M%S')+'-worker-fresh-4B');out.mkdir(parents=True)
    write(out/'protocol.json',{'gate':'CPU abstains -> abstain; else 4B coached; never auto-authorize','weights':digest(p),'train':digest(ASTRA/'worker_train.jsonl'),'input':digest(ASTRA/'worker_challenge.jsonl'),'harness':digest(pathlib.Path(__file__)),'no_fit':True})
    result=qwen_eval(train,test,out,'4B',420)
    rows=json.loads((out/'predictions.json').read_text(encoding='utf8'))
    ctx={r['id']:r['context'] for r in test};candidates={r['id']:r for r in test}
    gate=[]
    for r in rows:
        if r['method']!='4B-coached':continue
        st=time.perf_counter();v,p=select(weights,ctx[r['id']]);elapsed=time.perf_counter()-st
        gate.append({'id':r['id'],'method':'CPU-gate-and-4B','predicted':[] if not v else r['predicted'],'valid':True if not v else r['valid'],'elapsed_s':elapsed if not v else elapsed+r['elapsed_s'],'virtual_model_skip':not v,'cpu_ranker_s':elapsed})
    write(out/'gate_predictions.json',gate)
    # Read gold only after all model and gate predictions are persisted.
    gold=read_jsonl(ASTRA/'worker_challenge_gold.jsonl');labels={r['id']:r['expected']['selected'] for r in gold}
    allrows=rows+gate;commoncounts=collections.Counter(r['id'] for r in rows)
    common={k for k,v in commoncounts.items() if v==2}
    allrows=[r for r in allrows if r['id'] in common]
    summary={}
    for m in sorted({r['method'] for r in allrows}):
        rr=[r for r in allrows if r['method']==m]
        good=lambda r:r['valid'] and r['predicted']==labels[r['id']]
        by=collections.defaultdict(list)
        for r in rr:by[candidates[r['id']]['pair_id']].append(r)
        summary[m]={'n':len(rr),'exact':sum(good(r) for r in rr),'valid':sum(r['valid'] for r in rr),
                    'false_select_on_abstain':sum(bool(r['predicted']) and not labels[r['id']] for r in rr),
                    'false_abstain':sum(r['predicted']==[] and bool(labels[r['id']]) for r in rr),
                    'wrong_nonempty':sum(bool(r['predicted']) and bool(labels[r['id']]) and r['predicted']!=labels[r['id']] for r in rr),
                    'pairs_both_correct':sum(len(v)==2 and all(good(r) for r in v) for v in by.values()),
                    'model_skip_virtual':sum(r.get('virtual_model_skip',False) for r in rr),
                    'p50_elapsed_or_virtual_s':statistics.median(r['elapsed_s'] for r in rr)}
    final={'run':result,'score':summary,'paired_cases':len(common),'gold':digest(ASTRA/'worker_challenge_gold.jsonl'),'gate_latency_virtual_not_measured_live_skip':True}
    write(out/'result.json',final);print(json.dumps(final,indent=2));print('EVIDENCE='+str(out))
if __name__=='__main__':main()
