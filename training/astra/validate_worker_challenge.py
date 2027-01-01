"""Fresh worker paired challenge validator; never used as training data."""
from validate_export import *
def run():
    a=read(P/'worker_challenge.jsonl');g=read(P/'worker_challenge_gold.jsonl')
    assert len(a)==len(g)==len({r['id'] for r in a})==len({r['id'] for r in g})==24
    gold={r['id']:r for r in g}
    assert set(gold)=={r['id'] for r in a}
    assert all('expected' not in r for r in a)
    prior=[r for s in SPLITS for r in load('worker',s)]
    old_fam={r['family'] for r in prior};old_notes=[r['context']['note'] for r in prior]
    pairs=C.defaultdict(list);labels=C.Counter()
    for r in a:
        assert r['family'] not in old_fam
        assert all(norm(t)!=norm(r['context']['note']) and near(t,r['context']['note'])<.75 for t in old_notes)
        row={**r,**gold[r['id']]}
        labels[validate_worker(row)]+=1;pairs[row['pair_id']].append(row)
    assert labels==C.Counter({'select':12,'abstain':12}) and len(pairs)==12
    for a,b in pairs.values():
        assert {k:v for k,v in a['context'].items() if k!='note'}=={k:v for k,v in b['context'].items() if k!='note'}
        assert a['context']['note']!=b['context']['note']
        assert bool(a['expected']['selected'])!=bool(b['expected']['selected'])
    report={'validation':'PASS','rows':24,'pairs':12,'labels':dict(labels),'context_except_note_invariant':True,'family_disjoint':True,'sha256':{n:hashlib.sha256((P/n).read_bytes()).hexdigest() for n in ('worker_challenge.jsonl','worker_challenge_gold.jsonl')}}
    (P/'worker_challenge_validation.json').write_text(json.dumps(report,indent=2),encoding='utf8')
    print(json.dumps(report,indent=2))
if __name__=='__main__':run()
