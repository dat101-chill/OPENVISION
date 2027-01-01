"""Opt-in experimental Astra in-context teacher for the private VISION worker.
Pin training-only corpus and reproduce evaluated retrieval. No tool or data write.
"""
from __future__ import annotations
from functools import lru_cache
import hashlib,json,pathlib,re,unicodedata
ROOT=pathlib.Path(__file__).resolve().parent.parent
CORPUS=ROOT/'training'/'astra'/'worker_train.jsonl'
CORPUS_SHA256='9dd10f6762f31c6595b74e24e9ce051269f5cf24a5e26c9523fc9864eff80914'
def _norm(s):
    return ''.join(c for c in unicodedata.normalize('NFD',str(s).lower().replace('đ','d')) if unicodedata.category(c)!='Mn')
def _words(s):return re.findall(r'[a-z0-9]+',_norm(s))
def _grams(s,n):
    z=' '.join(_words(s))
    return {z[i:i+n] for i in range(max(0,len(z)-n+1))}
def _jaccard(a,b):return len(a&b)/max(1,len(a|b))
def _similarity(a,b):
    return .7*_jaccard(set(_words(a)),set(_words(b)))+.3*_jaccard(_grams(a,3),_grams(b,3))
def _read_corpus(path):
    with path.open("rb") as f:raw=f.read(65537)
    if len(raw)>65536 or hashlib.sha256(raw).hexdigest()!=CORPUS_SHA256:
        raise ValueError('Astra training corpus hash mismatch; experimental coach disabled')
    rows=[json.loads(x) for x in raw.decode('utf-8-sig').splitlines() if x.strip()]
    if len(rows)!=100 or len({r['id'] for r in rows})!=len(rows):raise ValueError('unexpected Astra corpus count')
    # The known frozen corpus is validated against the actual worker contract.
    # Re-check fields and candidate bounds; no holdout or arbitrary file content.
    for r in rows:
        if set(r)!={'id','family','context','expected'}:raise ValueError('teacher fields')
        c=r['context'];e=r['expected'];cs=c['candidates']
        if set(c)!={'goal_id','note','candidates','draft'} or len(c['note'].encode('utf8'))>600:raise ValueError('teacher context')
        if not 1<=len(cs)<=8 or len(set(cs))!=len(cs) or any(not re.fullmatch(r'[A-Za-z0-9_.-]{1,64}',x) for x in cs):raise ValueError('teacher candidate')
        if set(e)!={'selected'} or not isinstance(e['selected'],list) or len(e['selected'])>1 or any(x not in cs for x in e['selected']):raise ValueError('teacher output')
    return rows
@lru_cache(maxsize=1)
def _corpus():return _read_corpus(CORPUS)
def coach(payload,context):
    """Return new payload (same schema/hyperparameters); original stays unchanged."""
    rows=[r for r in _corpus() if len(json.dumps(r['context'],ensure_ascii=False).encode('utf8'))<=430]
    messages=[]
    for label in (True,False):
        candidate=[r for r in rows if bool(r['expected']['selected'])==label]
        if candidate:
            r=max(candidate,key=lambda r:(_similarity(context['note'],r['context']['note']),r['id']))
            messages.extend([{'role':'user','content':json.dumps(r['context'],ensure_ascii=False,separators=(',',':'))},
                             {'role':'assistant','content':json.dumps(r['expected'],ensure_ascii=False,separators=(',',':'))}])
    if len(messages)!=4:raise ValueError('Astra training examples unavailable')
    return {**payload,'messages':payload['messages'][:1]+messages+payload['messages'][1:]}
