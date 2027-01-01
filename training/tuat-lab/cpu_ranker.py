"""Train a tiny CPU supervised candidate ranker; no Qwen weights are modified.
Listwise softmax over eligible choices including explicit abstain.
Only teacher-labelled training and dev examples fit parameters; no test labels.
Artifact JSON, no pickle, no tool actions.
"""
from __future__ import annotations
from collections import Counter, defaultdict
import math,re,unicodedata,random,json,time,hashlib
from pathlib import Path
NONE="__ABSTAIN__"
SEED=20261229
def norm(s):
    return ''.join(c for c in unicodedata.normalize('NFD',str(s).lower().replace('đ','d')) if unicodedata.category(c)!='Mn')
def words(s):
    return re.findall(r'[a-z0-9]+',norm(s))
def grams(s,n):
    z=' '.join(words(s))
    return {z[i:i+n] for i in range(max(0,len(z)-n+1))}
def jaccard(a,b):
    return len(a&b)/max(1,len(a|b))
def features(context,choice):
    note=context['note']; cs=context['candidates']
    w=words(note); ns=' '.join(w); wc=Counter(w)
    f={'bias':1.0,'count':len(cs)/8, 'note_len':min(len(w),100)/100}
    # Context-only lexical features modulated by choice type; IDs not reused across sets.
    category='none' if choice==NONE else 'candidate'
    f['choice:'+category]=1.0
    for token,v in wc.items():
        f[f'{category}:w:{token}']=min(v,2)/2
    for n in (2,3):
        for i in range(len(w)-n+1):
            f[f'{category}:ng:{n}:'+ ' '.join(w[i:i+n])]=.5
    if choice==NONE:return f
    cw=words(choice); cset=set(cw); nset=set(w)
    cjoined=' '.join(cw); count=0
    pattern=r'(?<![a-z0-9])'+re.escape(cjoined)+r'(?![a-z0-9])'
    hit=list(re.finditer(pattern,ns)) if cjoined else []
    f['exact_id']=float(bool(hit));f['id_mentions']=min(len(hit),3)
    f['token_recall']=len(cset&nset)/max(1,len(cset))
    f['token_jaccard']=jaccard(cset,nset)
    f['character_overlap']=jaccard(grams(choice,3),grams(note,3))
    f['draft_match']=float(choice==context.get('draft'))
    for m in hit:
        left=ns[:m.start()].split()[-7:];right=ns[m.end():].split()[:7]
        for t in left:f['near_left:'+t]=1.0
        for t in right:f['near_right:'+t]=1.0
        for side,seq in [('L',left),('R',right)]:
            for i in range(len(seq)-1):f[f'near:{side}:'+seq[i]+' '+seq[i+1]]=1.0
    for c in cset:
        for token in nset:f[f'pair:{c}:{token}']=.15
    return f
def options(context):
    return list(context['candidates'])+[NONE]
def softmax(xs):
    e=[math.exp(x-max(xs)) for x in xs];s=sum(e)
    return [x/s for x in e]
def distribution(weights,context):
    opts=options(context)
    fs=[features(context,x) for x in opts]
    ps=softmax([sum(weights.get(k,0.0)*v for k,v in z.items()) for z in fs])
    return list(zip(opts,ps))
def select(weights,context):
    d=distribution(weights,context)
    x,p=max(d,key=lambda a:a[1])
    return ([] if x==NONE else [x]),p
def fit(examples,epochs=30,lr=.15):
    data=[]; labels=[]
    for ctx,expected in examples:
        choices=options(ctx)
        gold=expected[0] if expected else NONE
        if gold not in choices:raise ValueError('label not in candidate set')
        data.append([features(ctx,x) for x in choices]);labels.append(choices.index(gold))
    if not data:raise ValueError('no train data')
    rng=random.Random(SEED);weights=defaultdict(float);loss=[];order=list(range(len(data)))
    for epoch in range(epochs):
        rng.shuffle(order);total=0
        rate=lr/(1+.15*epoch)
        # L2 shrinkage on observed parameters, once per epoch.
        for k in list(weights):weights[k]*=.99
        for i in order:
            fs=data[i];yi=labels[i]
            p=softmax([sum(weights.get(k,0.)*v for k,v in z.items()) for z in fs])
            total-=math.log(max(p[yi],1e-12))
            for j,z in enumerate(fs):
                delta=rate*((j==yi)-p[j])
                for k,v in z.items():weights[k]+=delta*v
        loss.append(total/len(data))
    return dict(weights),loss
def lexical_baseline(ctx):
    n=set(words(ctx['note']))
    opts=[(len(set(words(c))&n)/max(1,len(set(words(c)))),c) for c in ctx['candidates']]
    opts.sort(reverse=True)
    if not opts or opts[0][0]==0 or len(opts)>1 and opts[0][0]==opts[1][0]:return []
    return [opts[0][1]]
def metrics(rows):
    n=len(rows)
    true_yes=sum(bool(x['expected']) for x in rows)
    pred_yes=sum(bool(x['predicted']) for x in rows)
    hit=sum(x['expected']==x['predicted'] for x in rows)
    good_yes=sum(bool(x['expected']) and x['expected']==x['predicted'] for x in rows)
    false_abstain=sum(bool(x['expected']) and not x['predicted'] for x in rows)
    false_select=sum(not x['expected'] and bool(x['predicted']) for x in rows)
    return {'n':n,'exact':hit,'correct_nonempty':good_yes,'true_nonempty':true_yes,'predicted_nonempty':pred_yes,'false_select_on_abstain':false_select,'false_abstain':false_abstain}
