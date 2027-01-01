"""V2 paired curriculum validation, independent of fitting; no model calls."""
from validate_export import *
def validated_row(r):
    facts=r['case']['facts'];exp=r['expected']
    if exp['decision']=='deny' and facts.get('access')=='partial':
        assert any(v=='denied' and k.casefold() in r['case']['q'].casefold() for k,v in facts['permissions'].items()),r['id']
        copy={**r,'case':{**r['case'],'facts':{**facts,'access':'denied'}}}
        return validate_router(copy)
    return validate_router(r)
def load_holdout():
    a=read(P/'router_v2_holdout.jsonl');gold=read(P/'router_v2_holdout_gold.jsonl')
    assert len(a)==len(gold)==len({x['id'] for x in a})==len({x['id'] for x in gold})
    assert set(x['id'] for x in a)==set(x['id'] for x in gold)
    g={x['id']:x for x in gold}
    assert all(not {'expected','checks'}.intersection(r) for r in a)
    return [{**r,**g[r['id']]} for r in a]
def run():
    train=read(P/'router_v2_train.jsonl');hold=load_holdout()
    prior=[r for s in SPLITS for r in load('router',s)]+read(P/'router_challenge.jsonl')
    seen_fam={r['family'] for r in prior};seen_ids={r['id'] for r in prior}
    seen_text=[(r['id'],r['case']['q']) for r in prior]
    result={'validation':'PASS','scope':'separate V2 paired curriculum; no v1/challenge fitting changes','splits':{},'hashes':{}}
    for name,rows,target in [('train',train,56),('holdout',hold,28)]:
        assert len(rows)==target
        fam={r['family'] for r in rows}
        assert not seen_fam.intersection(fam)
        seen_fam.update(fam)
        pcs=C.defaultdict(list);labels=C.Counter()
        for r in rows:
            assert r['id'] not in seen_ids;rtext=r['case']['q']
            assert all(norm(t)!=norm(rtext) and near(t,rtext)<.75 for _,t in seen_text),(r['id'],'duplicate to previous splits')
            labels[validated_row(r)]+=1
            pcs[r['pair_id']].append(r);seen_ids.add(r['id'])
        for a,b in pcs.values():
            assert a['case']['facts']==b['case']['facts'] and a['case']['candidates']==b['case']['candidates']
            assert a['case']['q']!=b['case']['q']
            assert (a['expected']['decision'],a['expected']['candidate_id'])!=(b['expected']['decision'],b['expected']['candidate_id'])
        assert len(pcs)*2==len(rows)
        seen_text.extend((r['id'],r['case']['q']) for r in rows)
        result['splits'][name]={'rows':len(rows),'pairs':len(pcs),'labels':dict(labels),'families':len(fam)}
    write(P/'router_v2_sft_train.jsonl',[{'messages':messages('router',r)} for r in train])
    for n in ('router_v2_train.jsonl','router_v2_holdout.jsonl','router_v2_holdout_gold.jsonl','router_v2_sft_train.jsonl'):
        result['hashes'][n]=hashlib.sha256((P/n).read_bytes()).hexdigest()
    (P/'v2_validation.json').write_text(json.dumps(result,indent=2),encoding='utf8')
    print(json.dumps(result,indent=2))
if __name__=='__main__':run()
