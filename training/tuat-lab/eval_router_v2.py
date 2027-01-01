"""V2 curriculum experiment. Compare same frozen v1 head, same settings v2
(all original train + new intent counterfactuals), and simple baseline.
Astra's v1 challenge is diagnostic only, never in training. Gold separate.
"""
import pathlib,json,time,hashlib,collections
from eval_router_cpu import read,fit,predict,naive,choices,score,write,hashfile,ASTRA,ROOT
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def main():
    old=ROOT/'tuat-lab'/'runs'/'20261229-093411-router-cpu'/'router_weights.json'
    w1=json.loads(old.read_text(encoding='utf8'))['weights']
    train=read('router_train.jsonl');new=read('router_v2_train.jsonl')
    test=read('router_v2_holdout.jsonl')
    family=lambda rows:{x['family'] for x in rows}
    assert family(train+new).isdisjoint(family(test))
    assert family(new).isdisjoint(family(read('router_holdout.jsonl')+read('router_challenge.jsonl')))
    assert not any('expected' in r for r in test)
    out=ROOT/'tuat-lab'/'runs'/(time.strftime('%Y%m%d-%H%M%S')+'-router-v2');out.mkdir(parents=True)
    start=time.perf_counter();w2,loss=fit(train+new);elapsed=time.perf_counter()-start
    weights=out/'router_v2_weights.json';write(weights,{'format':'vision-cpu-router-v2','weights':w2,'loss':loss,'old_train_count':len(train),'new_train_count':len(new),'train_seconds':elapsed})
    preds=[]
    for r in test:
        for m,v in [('naive',naive(r['case'])),('cpu-v1',predict(r['case'],w1)),('cpu-v2',predict(r['case'],w2))]:
            assert (v['decision'],v['candidate_id']) in choices(r['case'])
            preds.append({'id':r['id'],'pair_id':r['pair_id'],'method':m,**v})
    write(out/'predictions.json',preds)
    gold=read('router_v2_holdout_gold.jsonl')
    by={r['id']:r['expected'] for r in gold}
    assert set(by)=={r['id'] for r in test}
    pairs={r['pair_id'] for r in test}
    both={}
    for m in ['naive','cpu-v1','cpu-v2']:
        both[m]=sum(all(r['decision']==by[r['id']]['decision'] and r['candidate_id']==by[r['id']]['candidate_id'] for r in preds if r['method']==m and r['pair_id']==p) for p in pairs)
    result={'train_old':len(train),'train_new':len(new),'fresh_holdout':len(test),'v1_weights_sha256':digest(old),'v2_weights_sha256':digest(weights),'training_s':elapsed,'same_fit_hyperparameters':True,'score':score(preds,gold),'pair_both_exact':both,'pairs':len(pairs),'holdout_gold_read_after_prediction':True,'no_actions':True,
    'hashes':{n:hashfile(ASTRA/n) for n in ['router_train.jsonl','router_v2_train.jsonl','router_v2_holdout.jsonl','router_v2_holdout_gold.jsonl']}}
    write(out/'result.json',result);print(json.dumps(result,indent=2));print('EVIDENCE='+str(out))
if __name__=='__main__':main()
