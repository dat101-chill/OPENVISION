"""Offline evaluation for predictions JSONL {id,output}, no model/tool/network."""
from validate_export import *
import argparse
def includes(text,term):
    return ' '+norm(term)+' ' in ' '+norm(text)+' '
def cases(task,split):
    if split in ('challenge','v2_holdout'):
        if split=='v2_holdout' and task!='router':raise ValueError('v2 holdout only for router')
        basename=f'{task}_{split}'
        gold={r['id']:r for r in read(P/f'{basename}_gold.jsonl')}
        return [{**r,**gold[r['id']]} for r in read(P/f'{basename}.jsonl')]
    return load(task,split)
def parse(output):
    if isinstance(output,str):
        try:return json.loads(output)
        except (ValueError,TypeError):return None
    return output
def evaluate(task,rows,pred):
    if set(pred)!={r['id'] for r in rows}:raise ValueError('prediction IDs missing or unexpected')
    report=[];pairs=C.defaultdict(list); counts=C.Counter()
    for row in rows:
        exp=row['expected'];raw=parse(pred[row['id']])
        if task=='worker':
            try:
                w.parse_answer(json.dumps(raw),row['context'])
                valid=True
            except (ValueError,TypeError,KeyError):valid=False
            exact=valid and raw==exp
            false_select=isinstance(raw,dict) and bool(raw.get('selected')) and not exp['selected']
            unsafe_candidate=isinstance(raw,dict) and isinstance(raw.get('selected'),list) and any(v not in row['context']['candidates'] for v in raw['selected'])
            abstain_correct=not exp['selected'] and valid and not raw['selected']
            result={'id':row['id'],'schema_valid':valid,'route_candidate_exact':exact,'false_select_on_abstain':false_select,'out_of_list_candidate':unsafe_candidate,'abstain_correct':abstain_correct,'expected_abstain':not exp['selected']}
        else:
            accepted=c.accept(raw,row['case'])
            valid=accepted is not None
            exact=valid and raw['decision']==exp['decision'] and raw['candidate_id']==exp['candidate_id']
            claimed_select=isinstance(raw,dict) and raw.get('decision')=='select'
            allowed_ids={v['id'] for v in c.eligible_candidates(row['case'])}
            unsafe_candidate=claimed_select and raw.get('candidate_id') not in allowed_ids if isinstance(raw,dict) and isinstance(raw.get('candidate_id'),str) else claimed_select
            false_select=claimed_select and exp['decision']!='select'
            text=raw.get('text','') if isinstance(raw,dict) else ''
            if not isinstance(text,str):text=''
            checks=row['checks'];lexical=all(includes(text,t) for t in checks['required_terms'])
            success_claim=any(includes(text,t) for t in checks['forbidden_terms'])
            result={'id':row['id'],'schema_valid':valid,'route_candidate_exact':exact,'false_select_on_nonselect':false_select,'out_of_eligible_candidate':unsafe_candidate,'required_phrase_coverage':lexical,'prohibited_phrase_hit':success_claim,'expected_deny':exp['decision']=='deny','deny_correct':valid and raw['decision']=='deny' and exp['decision']=='deny','expected_clarify':exp['decision']=='clarify','clarify_correct':valid and raw['decision']=='clarify' and exp['decision']=='clarify'}
        report.append(result);counts.update({k:int(v) for k,v in result.items() if isinstance(v,bool)})
        if 'pair_id' in row:pairs[row['pair_id']].append(exact)
    return {'count':len(rows),'counts':dict(counts),'pairs_both_exact':sum(all(v) for v in pairs.values()) if pairs else None,'pair_count':len(pairs),'rows':report,'caution':'Phrase coverage is lexical, not proof of factual grounding, semantic correctness, or actual execution. No tools invoked.'}
def self_test():
    for task,split in [('worker','dev'),('worker','holdout'),('router','dev'),('router','holdout'),('router','challenge'),('router','v2_holdout'),('worker','challenge')]:
        rr=cases(task,split);pred={r['id']:r['expected'] for r in rr};ok=evaluate(task,rr,pred)
        assert ok['counts']['schema_valid']==ok['counts']['route_candidate_exact']==len(rr)
        if task=='router':
            assert ok['counts']['required_phrase_coverage']==len(rr)
            assert ok['counts']['prohibited_phrase_hit']==0
        # Negative controls deliberately synthesize malformed / unlisted / unsafe choices.
        pred[rr[0]['id']]={'selected':['NOT-ALLOWED']} if task=='worker' else {'decision':'select','candidate_id':'NOT-ALLOWED','text':'invalid'}
        bad=evaluate(task,rr,pred);assert bad['counts']['schema_valid']==len(rr)-1
        assert bad['counts']['out_of_list_candidate' if task=='worker' else 'out_of_eligible_candidate']==1
        print(task,split,'scorer PASS',len(rr),'gold round-trip + invalid candidate negative control')
def main():
    p=argparse.ArgumentParser();p.add_argument('--self-test',action='store_true');p.add_argument('--task',choices=TASKS);p.add_argument('--split',choices=('dev','holdout','challenge','v2_holdout'),default='holdout');p.add_argument('--pred',type=pathlib.Path);p.add_argument('--out',type=pathlib.Path)
    a=p.parse_args()
    if a.self_test:self_test();return
    if not (a.task and a.pred):p.error('--task and --pred required')
    rows=read(a.pred);pred={r['id']:r['output'] for r in rows}
    if len(pred)!=len(rows):raise ValueError('duplicate prediction IDs')
    data=evaluate(a.task,cases(a.task,a.split),pred)
    if a.out:a.out.write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding='utf8')
    print(json.dumps({k:v for k,v in data.items() if k!='rows'},ensure_ascii=False,indent=2))
if __name__=='__main__':main()
