"""Separate locked counterfactual challenge validation; never used for fitting."""
from validate_export import *
def run_challenge():
    inputs=read(P/'router_challenge.jsonl')
    gold=read(P/'router_challenge_gold.jsonl')
    assert len(inputs)==len(gold)==len({r['id'] for r in inputs})==len({r['id'] for r in gold})==24
    by_id={r['id']:r for r in gold};assert set(by_id)=={r['id'] for r in inputs}
    pairs=C.defaultdict(list); labels=C.Counter(); prior=[r for split in SPLITS for r in load('router',split)]
    old_families={r['family'] for r in prior}
    old_ids={r['id'] for r in prior};old_texts=[(r['id'],r['case']['q']) for r in prior]
    for r in inputs:
        assert not {'expected','checks'}.intersection(r)
        assert r['id'] not in old_ids and r['family'] not in old_families
        assert all(norm(r['case']['q'])!=norm(t) and near(r['case']['q'],t)<.75 for _,t in old_texts)
        row={**r,**by_id[r['id']]}; exp=row['expected']; facts=row['case']['facts']
        # Partial access is new specifically for counterfactual challenge. Verify
        # the request refers to a denied resource named in the authoritative map.
        if exp['decision']=='deny' and facts.get('access')=='partial':
            assert any(v=='denied' and k.casefold() in row['case']['q'].casefold() for k,v in facts['permissions'].items())
            reduced={**row,'case':{**row['case'],'facts':{**facts,'access':'denied'}}}
            labels[validate_router(reduced)]+=1
        else:
            labels[validate_router(row)]+=1
        pairs[row['pair_id']].append(row)
    assert dict(labels)=={'reply':6,'select':6,'clarify':6,'deny':6},labels
    assert len(pairs)==12
    for pid,(a,b) in pairs.items():
        assert a['case']['facts']==b['case']['facts']
        assert a['case']['candidates']==b['case']['candidates']
        assert a['case']['q']!=b['case']['q']
        assert a['expected']['decision']!=b['expected']['decision']
    ret={'validation':'PASS','rows':24,'pairs':12,'labels':dict(labels),'facts_and_candidates_invariant':True,'families_disjoint':True,'sha256':{n:hashlib.sha256((P/n).read_bytes()).hexdigest() for n in ('router_challenge.jsonl','router_challenge_gold.jsonl')}}
    (P/'challenge_validation.json').write_text(json.dumps(ret,indent=2),encoding='utf8');print(json.dumps(ret,indent=2))
if __name__=='__main__':run_challenge()
